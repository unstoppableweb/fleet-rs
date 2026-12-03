//! REST pull-request gate pages and owned-branch fallback reads.

use std::fmt::Write as _;

use fleet_core::pull_request::{PullRequest, PullRequestState};
use http::{HeaderMap, Method, header::LINK};
use serde_json::Value;

use crate::{GatePage, Github, GithubError, Lane, PrHead, RepoId, Resource};

const PER_PAGE: u32 = 100;

impl Github {
    /// Read one updated-ordered pull-request gate page.
    ///
    /// Updated ordering follows Canopy's archive list
    /// (`apps/desktop-app/src/main/lib/github-pr.ts:747-771`), and state
    /// mapping follows its REST mapping
    /// (`apps/desktop-app/src/main/lib/github-pr.ts:695-703,1055-1069`).
    /// Pagination uses GitHub's `Link` relation.
    pub async fn gate(
        &self,
        repo: &RepoId,
        page: u32,
        lane: Lane,
    ) -> Result<GatePage, GithubError> {
        let path = repo_path(repo)?;
        let url = format!(
            "{}/repos/{}/{}/pulls?state=all&sort=updated&direction=desc&per_page={PER_PAGE}&page={page}",
            self.config().api_base.trim_end_matches('/'),
            path.owner,
            path.name,
        );
        let response = self
            .request(
                Method::GET,
                url,
                None,
                Some(format!("pulls.list:{}:all:{page}", path.cache_repo_key)),
                lane,
                Resource::Core,
            )
            .await?;
        Ok(GatePage {
            not_modified: response.not_modified,
            prs: parse_gate_page(&response.body)?,
            has_next: link_has_next(&response.headers),
        })
    }

    /// Resolve the newest REST result for a repository-owned branch.
    ///
    /// This is the bounded REST fallback for a sweep candidate that might be
    /// masked by a fork
    /// (`apps/desktop-app/src/main/lib/github-pr-sweep.ts:391-443`); the head
    /// filter, open-first lookup, and state-specific conditional reads follow
    /// Canopy's owned-branch query
    /// (`apps/desktop-app/src/main/lib/github-pr.ts:1381-1409`).
    pub async fn lookup_owned(
        &self,
        repo: &RepoId,
        branch: &str,
        lane: Lane,
    ) -> Result<Option<PullRequest>, GithubError> {
        let path = repo_path(repo)?;
        let encoded_head = percent_encode(&format!("{}:{branch}", repo.owner));
        let api_base = self.config().api_base.trim_end_matches('/').to_owned();
        let url = |state: &str| {
            format!(
                "{api_base}/repos/{}/{}/pulls?head={encoded_head}&state={state}&per_page=1",
                path.owner, path.name,
            )
        };
        let cache_key =
            |state: &str| format!("pulls.head:{}:{state}:{branch}", path.cache_repo_key);
        let response = self
            .request(
                Method::GET,
                url("open"),
                None,
                Some(cache_key("open")),
                lane,
                Resource::Core,
            )
            .await?;
        let response = if parse_rest_array(&response.body)?.is_empty() {
            self.request(
                Method::GET,
                url("all"),
                None,
                Some(cache_key("all")),
                lane,
                Resource::Core,
            )
            .await?
        } else {
            response
        };
        let candidates = parse_rest_array(&response.body)?;
        let Some(candidate) = candidates.first() else {
            return Ok(None);
        };
        let head_owner = parse_head_owner(candidate)?;
        if !head_owner
            .as_deref()
            .is_some_and(|owner| owner.eq_ignore_ascii_case(&repo.owner))
        {
            return Ok(None);
        }
        parse_pull_request(candidate).map(Some)
    }
}

struct RepoPath {
    owner: String,
    name: String,
    cache_repo_key: String,
}

fn repo_path(repo: &RepoId) -> Result<RepoPath, GithubError> {
    if !valid_repo_part(&repo.owner) || !valid_repo_part(&repo.name) {
        return Err(invalid("invalid repository identifier"));
    }
    let owner = repo.owner.as_str();
    let name = repo.name.as_str();
    Ok(RepoPath {
        owner: percent_encode(owner),
        name: percent_encode(name),
        cache_repo_key: format!(
            "{}/{}",
            owner.to_ascii_lowercase(),
            name.to_ascii_lowercase()
        ),
    })
}

fn valid_repo_part(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn parse_gate_page(body: &Value) -> Result<Vec<PrHead>, GithubError> {
    parse_rest_array(body)?.iter().map(parse_pr_head).collect()
}

fn parse_rest_array(body: &Value) -> Result<&[Value], GithubError> {
    body.as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| invalid("malformed REST pull request list"))
}

fn parse_pr_head(value: &Value) -> Result<PrHead, GithubError> {
    let Some(pr) = value.as_object() else {
        return Err(invalid("malformed REST pull request"));
    };
    let number = required_u32(pr, "number")?;
    let head = required_object(pr, "head")?;
    let head_ref = required_nonempty_compact_string(head, "ref")?;
    let head_owner = parse_head_repository_owner(head)?.map(Into::into);
    let updated_at = required_timestamp(pr, "updated_at")?;
    let state = parse_state(pr)?;
    Ok(PrHead {
        number,
        head_ref,
        head_owner,
        updated_at,
        state,
    })
}

fn parse_pull_request(value: &Value) -> Result<PullRequest, GithubError> {
    let Some(pr) = value.as_object() else {
        return Err(invalid("malformed REST pull request"));
    };
    let number = required_u32(pr, "number")?;
    let url = required_nonempty_string(pr, "html_url")?;
    let title = required_nonempty_string(pr, "title")?;
    let state = parse_state(pr)?;
    let updated_at = required_timestamp(pr, "updated_at")?;
    let base = required_object(pr, "base")?;
    let base_ref = required_nonempty_compact_string(base, "ref")?;
    let body = match pr.get("body") {
        Some(Value::String(body)) => body.as_str(),
        Some(Value::Null) => "",
        _ => return Err(invalid("malformed REST pull request body")),
    };
    let author = optional_login(pr.get("user"))?.map(Into::into);
    Ok(PullRequest {
        number,
        url,
        title,
        state,
        merge_queue: None,
        checks: None,
        body_preview: PullRequest::preview_of(body),
        author,
        updated_at,
        base_ref,
    })
}

fn parse_state(pr: &serde_json::Map<String, Value>) -> Result<PullRequestState, GithubError> {
    let merged = match pr.get("merged_at") {
        Some(Value::Null) => false,
        Some(Value::String(value)) => {
            crate::timestamp::parse(value)
                .ok_or_else(|| invalid("malformed REST pull request timestamp"))?;
            true
        }
        _ => return Err(invalid("malformed REST pull request state")),
    };
    let draft = pr
        .get("draft")
        .and_then(Value::as_bool)
        .ok_or_else(|| invalid("malformed REST pull request state"))?;
    let state = pr
        .get("state")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("malformed REST pull request state"))?;
    if merged {
        Ok(PullRequestState::Merged)
    } else {
        match state {
            "closed" => Ok(PullRequestState::Closed),
            "open" if draft => Ok(PullRequestState::Draft),
            "open" => Ok(PullRequestState::Open),
            _ => Err(invalid("malformed REST pull request state")),
        }
    }
}

fn parse_head_owner(value: &Value) -> Result<Option<String>, GithubError> {
    let Some(pr) = value.as_object() else {
        return Err(invalid("malformed REST pull request"));
    };
    let head = required_object(pr, "head")?;
    parse_head_repository_owner(head)
}

fn parse_head_repository_owner(
    head: &serde_json::Map<String, Value>,
) -> Result<Option<String>, GithubError> {
    match head.get("repo") {
        Some(Value::Null) | None => optional_login(head.get("user")),
        Some(Value::Object(repository)) => {
            let owner = required_object(repository, "owner")?;
            match owner.get("login") {
                Some(Value::String(login)) => Ok(Some(login.clone())),
                Some(Value::Null) => Ok(None),
                _ => Err(invalid("malformed REST identity")),
            }
        }
        Some(_) => Err(invalid("malformed REST identity")),
    }
}

fn optional_login(value: Option<&Value>) -> Result<Option<String>, GithubError> {
    let Some(value) = value else {
        return Err(invalid("malformed REST identity"));
    };
    if value.is_null() {
        return Ok(None);
    }
    let Some(user) = value.as_object() else {
        return Err(invalid("malformed REST identity"));
    };
    match user.get("login") {
        Some(Value::String(login)) if !login.is_empty() => Ok(Some(login.clone())),
        Some(Value::Null) => Ok(None),
        _ => Err(invalid("malformed REST identity")),
    }
}

fn required_object<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a serde_json::Map<String, Value>, GithubError> {
    object
        .get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("malformed REST pull request"))
}

fn required_u32(object: &serde_json::Map<String, Value>, key: &str) -> Result<u32, GithubError> {
    let number = object
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|number| u32::try_from(number).ok())
        .ok_or_else(|| invalid("malformed REST pull request"))?;
    if number == 0 {
        return Err(invalid("malformed REST pull request"));
    }
    Ok(number)
}

fn required_nonempty_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<String, GithubError> {
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| invalid("malformed REST pull request"))?;
    if value.is_empty() {
        return Err(invalid("malformed REST pull request"));
    }
    Ok(value)
}

fn required_nonempty_compact_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<compact_str::CompactString, GithubError> {
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("malformed REST pull request"))?;
    if value.is_empty() {
        return Err(invalid("malformed REST pull request"));
    }
    Ok(value.into())
}

fn required_timestamp(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<fleet_core::Timestamp, GithubError> {
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("malformed REST pull request timestamp"))?;
    crate::timestamp::parse(value).ok_or_else(|| invalid("malformed REST pull request timestamp"))
}

fn link_has_next(headers: &HeaderMap) -> bool {
    headers
        .get_all(LINK)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(link_value_has_next)
}

fn link_value_has_next(value: &str) -> bool {
    let mut start = 0;
    let mut in_angle = false;
    let mut in_quote = false;
    let mut escaped = false;
    for (index, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quote => escaped = true,
            '"' => in_quote = !in_quote,
            '<' if !in_quote => in_angle = true,
            '>' if !in_quote => in_angle = false,
            ',' if !in_quote && !in_angle => {
                if link_segment_has_next(&value[start..index]) {
                    return true;
                }
                start = index + ch.len_utf8();
            }
            _ => {}
        }
    }
    link_segment_has_next(&value[start..])
}

fn link_segment_has_next(segment: &str) -> bool {
    let segment = segment.trim_start();
    if !segment.starts_with('<') {
        return false;
    }
    let Some(end_target) = segment.find('>') else {
        return false;
    };
    let Some((_, parameters)) = segment[end_target + 1..].split_once(';') else {
        return false;
    };
    split_link_parameters(parameters)
        .into_iter()
        .any(|parameter| {
            let Some((name, value)) = parameter.split_once('=') else {
                return false;
            };
            if !name.trim().eq_ignore_ascii_case("rel") {
                return false;
            }
            let value = value.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .unwrap_or(value);
            value
                .split_ascii_whitespace()
                .any(|relation| relation.eq_ignore_ascii_case("next"))
        })
}

fn split_link_parameters(value: &str) -> Vec<&str> {
    let mut parameters = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (index, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ';' if !quoted => {
                parameters.push(&value[start..index]);
                start = index + ch.len_utf8();
            }
            _ => {}
        }
    }
    parameters.push(&value[start..]);
    parameters
}

fn invalid(message: &'static str) -> GithubError {
    GithubError::InvalidResponse(message.into())
}
