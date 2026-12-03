//! Batched GraphQL pull-request discovery.

use std::{collections::HashMap, fmt::Write as _};

use fleet_core::pull_request::{
    ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
};
use http::Method;
use serde_json::{Map, Value, json};

use crate::{Github, GithubError, Lane, Lookup, Resource, SweepItem};

const SWEEP_CHUNK_SIZE: usize = 25;
const PULL_REQUEST_FIELDS: &str = "number url title state isDraft updatedAt baseRefName headRefOid headRepositoryOwner { login } author { login } body isInMergeQueue mergeQueueEntry { position state estimatedTimeToMerge enqueuedAt } commits(last: 1) { nodes { commit { statusCheckRollup { state } } } }";

impl Github {
    /// Discover pull requests for a mixed-repository sweep in bounded GraphQL
    /// documents. Each result corresponds to the input item at the same index.
    ///
    /// Branch names and repository names are always GraphQL variables; aliases
    /// are generated from indices. The fields and aliases follow Canopy's
    /// sweep document (`apps/desktop-app/src/main/lib/github-pr-sweep.ts:62-75,94-129`)
    /// while packing branches across repositories.
    pub async fn sweep(&self, items: &[SweepItem], lane: Lane) -> Vec<Result<Lookup, GithubError>> {
        let mut results = Vec::with_capacity(items.len());
        for chunk in items.chunks(SWEEP_CHUNK_SIZE) {
            let chunk_results = self.sweep_chunk(chunk, lane).await;
            results.extend(chunk_results);
        }
        results
    }

    async fn sweep_chunk(
        &self,
        items: &[SweepItem],
        lane: Lane,
    ) -> Vec<Result<Lookup, GithubError>> {
        let mut repositories = Vec::new();
        let mut repository_indices = HashMap::with_capacity(items.len());
        let mut item_repository_indices = Vec::with_capacity(items.len());
        for item in items {
            let index = *repository_indices.entry(&item.repo).or_insert_with(|| {
                let index = repositories.len();
                repositories.push(&item.repo);
                index
            });
            item_repository_indices.push(index);
        }

        let mut variables = Map::new();
        let mut declarations = String::with_capacity(repositories.len() * 40 + items.len() * 40);
        for (index, repo) in repositories.iter().enumerate() {
            append_declaration(&mut declarations, &format!("r{index}_owner"));
            append_declaration(&mut declarations, &format!("r{index}_repo"));
            variables.insert(
                format!("r{index}_owner"),
                Value::String(repo.owner.to_string()),
            );
            variables.insert(
                format!("r{index}_repo"),
                Value::String(repo.name.to_string()),
            );
        }
        for (index, item) in items.iter().enumerate() {
            append_declaration(&mut declarations, &format!("b{index}_branch"));
            variables.insert(
                format!("b{index}_branch"),
                Value::String(item.branch.to_string()),
            );
        }

        let mut query = String::with_capacity(items.len() * 900 + 256);
        let _ = writeln!(query, "query PullRequestSweep({declarations}) {{");
        for (repo_index, _) in repositories.iter().enumerate() {
            let _ = writeln!(
                query,
                "  r{repo_index}: repository(owner: $r{repo_index}_owner, name: $r{repo_index}_repo) {{"
            );
            for (branch_index, item_repo_index) in item_repository_indices.iter().enumerate() {
                if *item_repo_index != repo_index {
                    continue;
                }
                let _ = writeln!(
                    query,
                    "    b{branch_index}: pullRequests(headRefName: $b{branch_index}_branch, states: [OPEN], first: 1, orderBy: {{ field: CREATED_AT, direction: DESC }}) {{ nodes {{ {PULL_REQUEST_FIELDS} }} }}"
                );
                let _ = writeln!(
                    query,
                    "    b{branch_index}_latest: pullRequests(headRefName: $b{branch_index}_branch, first: 1, orderBy: {{ field: CREATED_AT, direction: DESC }}) {{ nodes {{ {PULL_REQUEST_FIELDS} }} }}"
                );
            }
            query.push_str("  }\n");
        }
        query.push_str("  rateLimit { cost limit remaining resetAt }\n");
        query.push('}');

        let body = json!({ "query": query, "variables": variables });
        let response = match self
            .request(
                Method::POST,
                self.config().graphql_url.clone(),
                Some(body),
                None,
                lane,
                Resource::Graphql,
            )
            .await
        {
            Ok(response) => response,
            Err(error) => return vec![Err(error); items.len()],
        };

        if let Some(rate_limit) = response
            .body
            .get("data")
            .and_then(|data| data.get("rateLimit"))
        {
            let cost = rate_limit.get("cost").and_then(Value::as_u64);
            let limit = rate_limit.get("limit").and_then(Value::as_u64);
            let remaining = rate_limit.get("remaining").and_then(Value::as_u64);
            tracing::debug!(
                resource = "graphql",
                cost = ?cost,
                limit = ?limit,
                remaining = ?remaining,
                "GitHub GraphQL rate limit"
            );
        }

        decode_sweep_response(
            &response.body,
            items,
            &repositories,
            &item_repository_indices,
        )
    }
}

fn append_declaration(declarations: &mut String, name: &str) {
    if !declarations.is_empty() {
        declarations.push_str(", ");
    }
    let _ = write!(declarations, "${name}: String!");
}

fn decode_sweep_response(
    body: &Value,
    items: &[SweepItem],
    repositories: &[&crate::RepoId],
    item_repository_indices: &[usize],
) -> Vec<Result<Lookup, GithubError>> {
    let mut failures = vec![None; items.len()];
    let Some(root) = body.as_object() else {
        return invalid_for_all(items.len(), "malformed GraphQL response");
    };
    let Some(data) = root.get("data").and_then(Value::as_object) else {
        return invalid_for_all(items.len(), "malformed GraphQL response");
    };

    match root.get("errors") {
        None | Some(Value::Null) => {}
        Some(Value::Array(errors)) => {
            for error in errors {
                let Some(path) = error.get("path").and_then(Value::as_array) else {
                    set_all_failures(&mut failures, "GraphQL sweep failed");
                    continue;
                };
                if path.is_empty() {
                    set_all_failures(&mut failures, "GraphQL sweep failed");
                    continue;
                }
                match error_target(path, item_repository_indices, repositories.len()) {
                    ErrorTarget::All => set_all_failures(&mut failures, "GraphQL sweep failed"),
                    ErrorTarget::Repository(index) => {
                        for (item_index, repo_index) in
                            item_repository_indices.iter().copied().enumerate()
                        {
                            if repo_index == index {
                                failures[item_index] = Some(invalid("GraphQL sweep alias failed"));
                            }
                        }
                    }
                    ErrorTarget::Branch(index) => {
                        if let Some(failure) = failures.get_mut(index) {
                            *failure = Some(invalid("GraphQL sweep alias failed"));
                        }
                    }
                }
            }
        }
        Some(_) => set_all_failures(&mut failures, "malformed GraphQL errors"),
    }

    let mut decoded = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        if let Some(error) = failures[index].take() {
            decoded.push(Err(error));
            continue;
        }
        let repo_index = item_repository_indices[index];
        let repo_alias = format!("r{repo_index}");
        let Some(repo_value) = data.get(&repo_alias).and_then(Value::as_object) else {
            decoded.push(Err(invalid("malformed GraphQL repository result")));
            continue;
        };
        let open_alias = format!("b{index}");
        let latest_alias = format!("b{index}_latest");
        let (Some(open_value), Some(latest_value)) =
            (repo_value.get(&open_alias), repo_value.get(&latest_alias))
        else {
            decoded.push(Err(invalid("malformed GraphQL branch result")));
            continue;
        };
        decoded.push(select_candidate(open_value, latest_value, &item.repo.owner));
    }
    decoded
}

enum ErrorTarget {
    All,
    Repository(usize),
    Branch(usize),
}

fn error_target(
    path: &[Value],
    item_repository_indices: &[usize],
    repository_count: usize,
) -> ErrorTarget {
    let Some(first) = path.first().and_then(Value::as_str) else {
        return ErrorTarget::All;
    };
    if let Some(repo_index) = numeric_alias_index(first, 'r') {
        if repo_index >= repository_count {
            return ErrorTarget::All;
        }
        if let Some(branch_alias) = path.get(1).and_then(Value::as_str)
            && let Some(branch_index) = branch_alias_index(branch_alias)
        {
            return match item_repository_indices.get(branch_index) {
                Some(branch_repo_index) if *branch_repo_index == repo_index => {
                    ErrorTarget::Branch(branch_index)
                }
                Some(_) | None => ErrorTarget::Repository(repo_index),
            };
        }
        return ErrorTarget::Repository(repo_index);
    }
    if let Some(branch_index) = branch_alias_index(first) {
        return if branch_index < item_repository_indices.len() {
            ErrorTarget::Branch(branch_index)
        } else {
            ErrorTarget::All
        };
    }
    ErrorTarget::All
}

fn numeric_alias_index(alias: &str, prefix: char) -> Option<usize> {
    let digits = alias.strip_prefix(prefix)?;
    (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| digits.parse().ok())?
}

fn branch_alias_index(alias: &str) -> Option<usize> {
    let digits = alias.strip_prefix('b')?;
    let digits = digits.strip_suffix("_latest").unwrap_or(digits);
    (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| digits.parse().ok())?
}

fn select_candidate(open: &Value, latest: &Value, owner: &str) -> Result<Lookup, GithubError> {
    // An open fork candidate makes the lookup unresolved because it may mask
    // an older owned open PR, matching Canopy's owner check and fallback
    // (`apps/desktop-app/src/main/lib/github-pr-sweep.ts:391-443`).
    let open_node = first_node(open)?;
    let latest_node = first_node(latest)?;
    let open_candidate = open_node
        .map(|node| decode_candidate(node, true))
        .transpose()?;
    let latest_candidate = latest_node
        .map(|node| decode_candidate(node, false))
        .transpose()?;

    if let Some(candidate) = open_candidate {
        return Ok(
            if candidate
                .head_owner
                .as_deref()
                .is_some_and(|head_owner| head_owner.eq_ignore_ascii_case(owner))
            {
                Lookup::Found(candidate.pull_request)
            } else {
                Lookup::ForeignOnly
            },
        );
    }
    match latest_candidate {
        None => Ok(Lookup::NoPr),
        Some(candidate)
            if candidate
                .head_owner
                .as_deref()
                .is_some_and(|head_owner| head_owner.eq_ignore_ascii_case(owner)) =>
        {
            Ok(Lookup::Found(candidate.pull_request))
        }
        Some(_) => Ok(Lookup::ForeignOnly),
    }
}

fn first_node(connection: &Value) -> Result<Option<&Value>, GithubError> {
    let Some(connection) = connection.as_object() else {
        return Err(invalid("malformed GraphQL pull request connection"));
    };
    let Some(nodes) = connection.get("nodes").and_then(Value::as_array) else {
        return Err(invalid("malformed GraphQL pull request connection"));
    };
    match nodes.first() {
        None => Ok(None),
        Some(node) if node.is_object() => Ok(Some(node)),
        Some(_) => Err(invalid("malformed GraphQL pull request candidate")),
    }
}

struct Candidate {
    head_owner: Option<String>,
    pull_request: PullRequest,
}

fn decode_candidate(node: &Value, open_alias: bool) -> Result<Candidate, GithubError> {
    let Some(node) = node.as_object() else {
        return Err(invalid("malformed GraphQL pull request candidate"));
    };
    let raw_state = required_str(node, "state")?;
    let state = match raw_state {
        "OPEN" => PullRequestState::Open,
        "CLOSED" => PullRequestState::Closed,
        "MERGED" => PullRequestState::Merged,
        _ => return Err(invalid("malformed GraphQL pull request state")),
    };
    if open_alias && state != PullRequestState::Open {
        return Err(invalid("malformed GraphQL open pull request"));
    }
    let is_draft = required_bool(node, "isDraft")?;
    let state = if state == PullRequestState::Open && is_draft {
        PullRequestState::Draft
    } else {
        state
    };

    let number = required_u32(node, "number")?;
    let url = required_nonempty_string(node, "url")?;
    let title = required_nonempty_string(node, "title")?;
    let updated_at = parse_timestamp(required_str(node, "updatedAt")?)?;
    let base_ref = required_nonempty_compact_string(node, "baseRefName")?;
    let _head_sha = required_str(node, "headRefOid")?;
    let head_owner = optional_login(node.get("headRepositoryOwner"))?;
    let author = optional_login(node.get("author"))?.map(Into::into);
    let body = required_str(node, "body")?;
    let body_preview = PullRequest::preview_of(body);
    let checks = parse_checks(node.get("commits"))?;
    let is_in_merge_queue = required_bool(node, "isInMergeQueue")?;
    let merge_queue_value = node
        .get("mergeQueueEntry")
        .ok_or_else(|| invalid("malformed GraphQL merge queue result"))?;
    let merge_queue = parse_merge_queue(merge_queue_value, is_in_merge_queue, state)?;

    Ok(Candidate {
        head_owner,
        pull_request: PullRequest {
            number,
            url,
            title,
            state,
            merge_queue,
            checks,
            body_preview,
            author,
            updated_at,
            base_ref,
        },
    })
}

fn parse_checks(commits: Option<&Value>) -> Result<Option<ChecksState>, GithubError> {
    let Some(commits) = commits.and_then(Value::as_object) else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    let Some(nodes) = commits.get("nodes").and_then(Value::as_array) else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    let Some(node) = nodes.first() else {
        return Ok(None);
    };
    let Some(node) = node.as_object() else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    let Some(commit) = node.get("commit") else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    if commit.is_null() {
        return Ok(None);
    }
    let Some(commit) = commit.as_object() else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    let Some(rollup) = commit.get("statusCheckRollup") else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    if rollup.is_null() {
        return Ok(None);
    }
    let Some(rollup) = rollup.as_object() else {
        return Err(invalid("malformed GraphQL checks result"));
    };
    match required_str(rollup, "state")? {
        "SUCCESS" => Ok(Some(ChecksState::Passing)),
        "FAILURE" | "ERROR" => Ok(Some(ChecksState::Failing)),
        "PENDING" | "EXPECTED" => Ok(Some(ChecksState::Pending)),
        _ => Err(invalid("malformed GraphQL checks state")),
    }
}

fn parse_merge_queue(
    value: &Value,
    is_in_merge_queue: bool,
    state: PullRequestState,
) -> Result<Option<MergeQueueEntry>, GithubError> {
    if !matches!(value, Value::Null | Value::Object(_)) {
        return Err(invalid("malformed GraphQL merge queue result"));
    }
    if matches!(state, PullRequestState::Merged | PullRequestState::Closed) {
        return Ok(None);
    }
    let Some(entry) = value.as_object() else {
        return Ok(is_in_merge_queue.then_some(MergeQueueEntry {
            position: None,
            phase: MergeQueuePhase::Unknown,
            eta_secs: None,
            enqueued_at: None,
        }));
    };

    let position = optional_positive_u32(entry, "position")?;
    let phase = match required_str(entry, "state")? {
        "QUEUED" => MergeQueuePhase::Queued,
        "AWAITING_CHECKS" => MergeQueuePhase::AwaitingChecks,
        "MERGEABLE" => MergeQueuePhase::Mergeable,
        "LOCKED" => MergeQueuePhase::Locked,
        "UNMERGEABLE" => MergeQueuePhase::Unmergeable,
        _ => MergeQueuePhase::Unknown,
    };
    let eta_secs = optional_eta(entry, "estimatedTimeToMerge")?;
    let enqueued_at = optional_timestamp(entry, "enqueuedAt")?;
    Ok(Some(MergeQueueEntry {
        position,
        phase,
        eta_secs,
        enqueued_at,
    }))
}

fn optional_eta(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<u32>, GithubError> {
    let value = object
        .get(key)
        .ok_or_else(|| invalid("malformed GraphQL merge queue result"))?;
    if value.is_null() {
        return Ok(None);
    }
    let Some(number) = value.as_number() else {
        return Err(invalid("malformed GraphQL merge queue estimate"));
    };
    let Some(seconds) = number.as_u64() else {
        return Ok(None);
    };
    if seconds > 7 * 24 * 60 * 60 {
        return Ok(None);
    }
    Ok(u32::try_from(seconds).ok())
}

fn optional_positive_u32(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<u32>, GithubError> {
    let value = object
        .get(key)
        .ok_or_else(|| invalid("malformed GraphQL merge queue result"))?;
    if value.is_null() {
        return Ok(None);
    }
    let Some(value) = value.as_u64().and_then(|value| u32::try_from(value).ok()) else {
        return Err(invalid("malformed GraphQL merge queue position"));
    };
    if value == 0 {
        return Err(invalid("malformed GraphQL merge queue position"));
    }
    Ok(Some(value))
}

fn optional_timestamp(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<fleet_core::Timestamp>, GithubError> {
    let value = object
        .get(key)
        .ok_or_else(|| invalid("malformed GraphQL merge queue result"))?;
    if value.is_null() {
        return Ok(None);
    }
    let Some(value) = value.as_str() else {
        return Err(invalid("malformed GraphQL merge queue timestamp"));
    };
    crate::timestamp::parse(value)
        .map(Some)
        .ok_or_else(|| invalid("malformed GraphQL merge queue timestamp"))
}

fn optional_login(value: Option<&Value>) -> Result<Option<String>, GithubError> {
    let Some(value) = value else {
        return Err(invalid("malformed GraphQL identity"));
    };
    if value.is_null() {
        return Ok(None);
    }
    let Some(user) = value.as_object() else {
        return Err(invalid("malformed GraphQL identity"));
    };
    match user.get("login") {
        Some(Value::String(login)) if !login.is_empty() => Ok(Some(login.clone())),
        Some(Value::Null) => Ok(None),
        _ => Err(invalid("malformed GraphQL identity")),
    }
}

fn required_str<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a str, GithubError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("malformed GraphQL pull request candidate"))
}

fn required_nonempty_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<String, GithubError> {
    let value = required_str(object, key)?;
    if value.is_empty() {
        return Err(invalid("malformed GraphQL pull request candidate"));
    }
    Ok(value.to_owned())
}

fn required_nonempty_compact_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<compact_str::CompactString, GithubError> {
    let value = required_str(object, key)?;
    if value.is_empty() {
        return Err(invalid("malformed GraphQL pull request candidate"));
    }
    Ok(value.into())
}

fn required_bool(object: &serde_json::Map<String, Value>, key: &str) -> Result<bool, GithubError> {
    object
        .get(key)
        .and_then(Value::as_bool)
        .ok_or_else(|| invalid("malformed GraphQL pull request candidate"))
}

fn required_u32(object: &serde_json::Map<String, Value>, key: &str) -> Result<u32, GithubError> {
    let number = object
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|number| u32::try_from(number).ok())
        .ok_or_else(|| invalid("malformed GraphQL pull request candidate"))?;
    if number == 0 {
        return Err(invalid("malformed GraphQL pull request candidate"));
    }
    Ok(number)
}

fn parse_timestamp(value: &str) -> Result<fleet_core::Timestamp, GithubError> {
    crate::timestamp::parse(value)
        .ok_or_else(|| invalid("malformed GraphQL pull request timestamp"))
}

fn invalid(message: &'static str) -> GithubError {
    GithubError::InvalidResponse(message.into())
}

fn invalid_for_all(count: usize, message: &'static str) -> Vec<Result<Lookup, GithubError>> {
    (0..count).map(|_| Err(invalid(message))).collect()
}

fn set_all_failures(failures: &mut [Option<GithubError>], message: &'static str) {
    for failure in failures {
        *failure = Some(invalid(message));
    }
}
