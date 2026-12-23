use std::collections::HashSet;

use fleet_core::pull_request::PR_VIEW_FIELDS;
use http::Method;
use serde_json::{Map, Value, json};

use crate::{AuthState, Github, GithubError, Lane, RepoId, Resource};

const CHECKS: &str = r"
commits(last: 1) { nodes { commit { oid statusCheckRollup {
  contexts(first: 100, after: $after) {
    totalCount pageInfo { hasNextPage endCursor }
    nodes {
      __typename
      ... on CheckRun {
        id name status conclusion startedAt completedAt detailsUrl
        checkSuite { workflowRun { workflow { name } } }
      }
      ... on StatusContext { id context state targetUrl createdAt }
    }
  }
} } } }";

const ZERO_TIME: &str = "0001-01-01T00:00:00Z";
const MAX_CHECKS: usize = 10_000;
const MAX_BYTES: usize = 8 * 1024 * 1024;

type Fields = Map<String, Value>;

fn invalid() -> GithubError {
    GithubError::InvalidResponse("incomplete pull request data".into())
}

fn text(value: &Value) -> Result<&str, GithubError> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(invalid)
}

fn oid(value: &Value) -> Result<&str, GithubError> {
    let sha = text(value)?;
    if sha.len() != 40 || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    Ok(sha)
}

fn nullable<'a>(node: &'a Value, key: &str, default: &'a str) -> Result<&'a str, GithubError> {
    match node.get(key) {
        Some(Value::Null) => Ok(default),
        Some(Value::String(value)) => Ok(value),
        _ => Err(invalid()),
    }
}

fn check(node: &Value) -> Result<Value, GithubError> {
    match text(&node["__typename"])? {
        "CheckRun" => {
            let mut workflow = node;
            for key in ["checkSuite", "workflowRun", "workflow", "name"] {
                workflow = workflow.get(key).ok_or_else(invalid)?;
                if workflow.is_null() {
                    break;
                }
            }
            let workflow = if workflow.is_null() {
                ""
            } else {
                workflow.as_str().ok_or_else(invalid)?
            };
            Ok(json!({
                "__typename":"CheckRun", "name":text(&node["name"])?, "workflowName":workflow,
                "status":text(&node["status"])?, "conclusion":nullable(node, "conclusion", "")?,
                "startedAt":nullable(node, "startedAt", ZERO_TIME)?,
                "completedAt":nullable(node, "completedAt", ZERO_TIME)?,
                "detailsUrl":nullable(node, "detailsUrl", "")?
            }))
        }
        "StatusContext" => Ok(json!({
            "__typename":"StatusContext", "context":text(&node["context"])?,
            "state":text(&node["state"])?, "targetUrl":nullable(node, "targetUrl", "")?,
            "startedAt":text(&node["createdAt"])?
        })),
        _ => Err(invalid()),
    }
}

#[derive(Default)]
struct Checks {
    nodes: Vec<Value>,
    ids: HashSet<String>,
    total: Option<usize>,
    after: Option<String>,
    bytes: usize,
}

impl Checks {
    fn append(&mut self, pr: &Value, head: &str) -> Result<(), GithubError> {
        let [last] = pr["commits"]["nodes"]
            .as_array()
            .ok_or_else(invalid)?
            .as_slice()
        else {
            return Err(invalid());
        };
        let commit = &last["commit"];
        if oid(&commit["oid"])? != head {
            return Err(GithubError::HeadChanged);
        }
        let rollup = commit.get("statusCheckRollup").ok_or_else(invalid)?;
        if rollup.is_null() && self.total.is_none() {
            return Ok(());
        }
        let contexts = &rollup["contexts"];
        let total = contexts["totalCount"]
            .as_u64()
            .and_then(|count| usize::try_from(count).ok())
            .ok_or_else(invalid)?;
        if total > MAX_CHECKS || *self.total.get_or_insert(total) != total {
            return Err(invalid());
        }
        let nodes = contexts["nodes"].as_array().ok_or_else(invalid)?;
        if nodes.len() > 100 || (nodes.is_empty() && total != 0) {
            return Err(invalid());
        }
        for node in nodes {
            let id = text(&node["id"])?;
            let entry = check(node)?;
            self.bytes += id.len() + entry.to_string().len();
            if self.bytes > MAX_BYTES || !self.ids.insert(id.to_owned()) {
                return Err(invalid());
            }
            self.nodes.push(entry);
        }
        let page = &contexts["pageInfo"];
        match page["hasNextPage"].as_bool() {
            Some(true) if self.nodes.len() < total => {
                let cursor = text(&page["endCursor"])?;
                if self.after.as_deref() == Some(cursor) {
                    return Err(invalid());
                }
                self.after = Some(cursor.to_owned());
            }
            Some(false) if self.nodes.len() == total => self.after = None,
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

fn query(fields: &[String]) -> String {
    let mut select = String::from("number headRefOid");
    let mut cursor = "";
    for &name in PR_VIEW_FIELDS {
        if !fields.iter().any(|field| field == name) {
            continue;
        }
        select.push(' ');
        select.push_str(match name {
            "number" | "headRefOid" => continue,
            "mergeCommit" => "mergeCommit { oid }",
            "statusCheckRollup" => {
                cursor = ", $after: String";
                CHECKS
            }
            _ => name,
        });
    }
    format!("query($owner: String!, $name: String!, $number: Int!{cursor}) {{
        repository(owner: $owner, name: $name) {{ nameWithOwner pullRequest(number: $number) {{ {select} }} }}
        rateLimit {{ cost limit remaining resetAt }}
    }}")
}

fn project(pr: &Value, fields: &[String], head: &str) -> Result<Fields, GithubError> {
    let mut result = Fields::new();
    result.insert("headRefOid".into(), Value::from(head));
    for field in fields {
        let value = &pr[field];
        let selected = match field.as_str() {
            "headRefOid" | "statusCheckRollup" => continue,
            "mergeCommit" if pr.get(field).is_some_and(Value::is_null) => Value::Null,
            "mergeCommit" => json!({"oid":oid(&value["oid"])?}),
            "number" => value.clone(),
            "isDraft" => Value::Bool(value.as_bool().ok_or_else(invalid)?),
            _ => Value::from(text(value)?),
        };
        result.insert(field.clone(), selected);
    }
    Ok(result)
}

impl Github {
    pub async fn pr_view(
        &self,
        repo: &RepoId,
        number: i32,
        fields: &[String],
    ) -> Result<(u64, Fields), GithubError> {
        if number <= 0
            || fields.is_empty()
            || fields.len() > PR_VIEW_FIELDS.len()
            || fields
                .iter()
                .any(|name| !PR_VIEW_FIELDS.contains(&name.as_str()))
        {
            return Err(invalid());
        }
        if self.auth().await != AuthState::Ready {
            return Err(GithubError::NotAuthenticated);
        }
        let generation = self.generation();
        let query = query(fields);
        let rollup = fields.iter().any(|field| field == "statusCheckRollup");
        let mut checks = Checks::default();
        let mut bound = None;
        loop {
            let mut variables = json!({"owner":repo.owner, "name":repo.name, "number":number});
            if rollup {
                variables["after"] = json!(checks.after);
            }
            let response = self
                .request(
                    Method::POST,
                    self.config().graphql_url.clone(),
                    Some(json!({"query":query, "variables":variables})),
                    None,
                    Lane::Background,
                    Resource::Graphql,
                )
                .await?;
            if generation != self.generation() {
                return Err(GithubError::NotAuthenticated);
            }
            let body = response.body;
            if body
                .get("errors")
                .is_some_and(|errors| !errors.as_array().is_some_and(Vec::is_empty))
            {
                return Err(invalid());
            }
            let repository = &body["data"]["repository"];
            let pr = &repository["pullRequest"];
            if !text(&repository["nameWithOwner"])?.eq_ignore_ascii_case(&repo.to_string())
                || pr["number"] != number
            {
                return Err(invalid());
            }
            let head = oid(&pr["headRefOid"])?;
            if bound.as_deref().is_some_and(|previous| previous != head) {
                return Err(GithubError::HeadChanged);
            }
            if rollup {
                checks.append(pr, head)?;
                if checks.after.is_some() {
                    bound = Some(head.to_owned());
                    continue;
                }
            }
            let mut result = project(pr, fields, head)?;
            if rollup {
                result.insert("statusCheckRollup".into(), Value::Array(checks.nodes));
            }
            return Ok((generation, result));
        }
    }
}
