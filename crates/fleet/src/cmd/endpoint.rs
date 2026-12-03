//! `fleet endpoint ...` and the route view of `fleet session route`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    GOOGLE_ACCOUNT_RISK_NOTICE, SecretRef,
};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_core::{EndpointId, SessionId};
use fleet_protocol::{EndpointInfo, EndpointSource, EndpointTest, SessionRoute, TestFailure};

use crate::cli::{EndpointAdd, EndpointApiArg, EndpointAuthArg, EndpointCommand, EndpointViaArg};
use crate::ctx::Ctx;
use crate::out::{Table, json, line, note};

pub(crate) async fn run(ctx: &Ctx, command: EndpointCommand) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        EndpointCommand::List => {
            let endpoints = client.list_endpoints().await.context("list endpoints")?;
            if ctx.json {
                json(&endpoints)?;
            } else {
                table(&endpoints).print(
                    "no endpoint profiles (add one with `fleet endpoint add`, or declare [[account_proxy]] in config.toml)",
                )?;
            }
        }
        EndpointCommand::Add(args) => {
            let existing = find(&client, &args.name).await?;
            let profile = build(args, existing.map(|e| e.profile.id))?;
            let info = client
                .put_endpoint(profile)
                .await
                .context("save endpoint")?;
            if ctx.json {
                json(&info)?;
            } else {
                line(&format!(
                    "saved endpoint {} ({}) -> {}",
                    info.profile.name, info.profile.id, info.profile.base_url
                ))?;
            }
        }
        EndpointCommand::Rm { endpoint } => {
            let id = resolve(&client, &endpoint).await?.id;
            client
                .remove_endpoint(id)
                .await
                .context("remove endpoint")?;
            if ctx.json {
                json(&serde_json::json!({ "endpoint": id, "status": "removed" }))?;
            } else {
                line(&format!("removed endpoint {id}"))?;
            }
        }
        EndpointCommand::Test { endpoint } => {
            let id = resolve(&client, &endpoint).await?.id;
            let test = client.test_endpoint(id).await.context("test endpoint")?;
            if ctx.json {
                json(&test)?;
            } else {
                for text in test_lines(&test) {
                    line(&text)?;
                }
            }
            if !test.ok {
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Model ids `fleet endpoint test` spells out (the daemon sends up to 64).
const MODELS_SHOWN: usize = 5;

/// What `fleet endpoint test` prints.
fn test_lines(test: &EndpointTest) -> Vec<String> {
    let outcome = match (&test.error, test.status) {
        (Some(error), _) => format!("failed: {error}"),
        (None, Some(status)) if test.ok => format!("ok ({status})"),
        (None, Some(status)) => format!("answered {status}"),
        (None, None) => "no answer".to_owned(),
    };
    let mut lines = vec![format!(
        "{} GET {}: {outcome} in {} ms",
        test.name, test.path, test.elapsed_ms
    )];
    if let Some(version) = &test.proxy_version {
        lines.push(format!("  proxy version {version}"));
    }
    if test.models_total > 0 {
        let shown: Vec<&str> = test
            .models
            .iter()
            .take(MODELS_SHOWN)
            .map(String::as_str)
            .collect();
        let more = if usize::try_from(test.models_total).map_or(true, |n| n > shown.len()) {
            ", ..."
        } else {
            ""
        };
        lines.push(format!(
            "  models: {} ({}{more})",
            test.models_total,
            shown.join(", ")
        ));
    }
    for a in &test.attribution {
        if let Some(value) = &a.last_value {
            lines.push(format!("  {}: {value}", a.header));
        }
    }
    if let Some(failure) = test.failure {
        lines.push(format!("  hint: {}", hint(failure)));
    }
    lines
}

/// Advice for a failed test, by reason (the daemon's `error` says what
/// happened; this says what to do next).
const fn hint(failure: TestFailure) -> &'static str {
    match failure {
        TestFailure::Credentials => {
            "check the profile's secret reference (env:NAME is read from the daemon's environment; file:PATH must be readable; keychain:SERVICE/ACCOUNT must exist)"
        }
        TestFailure::Unreachable => {
            "start the proxy, or fix the host, port and scheme of the URL (`fleet endpoint add` with the same name updates it)"
        }
        TestFailure::Timeout => {
            "the upstream is slow or not reachable from this machine; retry, or check the proxy's load and the network path"
        }
        TestFailure::Unauthorized => {
            "the key is missing or wrong; for an account proxy use its client key, not a provider key (`--auth bearer --secret ...`)"
        }
        TestFailure::NotFound => {
            "use the proxy's root as the URL; only OpenAI-style profiles end in /v1"
        }
        TestFailure::Rejected => {
            "the upstream refused the request; check the profile's API kind and the proxy's logs"
        }
        TestFailure::ServerError => "the upstream is failing; check its logs and retry",
        TestFailure::Other => {
            "check that the URL points at the proxy itself and not at a page that redirects"
        }
    }
}

/// The harnesses or agents that use this profile by default; `-`
/// for none.
fn default_column(info: &EndpointInfo) -> String {
    if info.default_for.is_empty() && info.default_for_agents.is_empty() {
        return "-".to_owned();
    }
    info.default_for
        .iter()
        .map(|kind| match kind {
            HarnessKind::Claude => "claude",
            HarnessKind::Codex => "codex",
            HarnessKind::Acp => "acp",
            HarnessKind::Fake => "fake",
        })
        .chain(
            info.default_for_agents
                .iter()
                .filter_map(|harness| harness.agent.as_deref()),
        )
        .collect::<Vec<_>>()
        .join(",")
}

fn table(endpoints: &[EndpointInfo]) -> Table {
    let mut table = Table::new(&[
        "NAME", "ID", "API", "VIA", "AUTH", "URL", "SOURCE", "DEFAULT", "PROXY",
    ]);
    for info in endpoints {
        let p = &info.profile;
        table.row(vec![
            p.name.to_string(),
            p.id.to_string(),
            api_name(p.api).to_owned(),
            match p.via {
                EndpointVia::Gateway => "gateway",
                EndpointVia::Direct => "direct",
            }
            .to_owned(),
            match &p.auth {
                EndpointAuth::None => "none".to_owned(),
                EndpointAuth::Bearer { secret } => format!("bearer {}", secret.0),
                EndpointAuth::ApiKey { secret } => format!("api-key {}", secret.0),
            },
            p.base_url.clone(),
            match (info.source, info.shadowed) {
                (EndpointSource::Config, _) => "config".to_owned(),
                (EndpointSource::Store, true) => "store (shadowed)".to_owned(),
                (EndpointSource::Store, false) => "store".to_owned(),
            },
            default_column(info),
            info.connection
                .as_ref()
                .map_or_else(|| "-".to_owned(), ToString::to_string),
        ]);
    }
    table
}

const fn api_name(api: EndpointApi) -> &'static str {
    match api {
        EndpointApi::Anthropic => "anthropic",
        EndpointApi::OpenAiResponses => "openai-responses",
        EndpointApi::OpenAiChat => "openai-chat",
        EndpointApi::Gemini => "gemini",
        EndpointApi::Unknown => "unknown",
    }
}

fn build(args: EndpointAdd, id: Option<EndpointId>) -> Result<EndpointProfile> {
    let secret = args.secret.map(|s| SecretRef(s.into()));
    let auth = match (args.auth, secret) {
        (EndpointAuthArg::None, None) => EndpointAuth::None,
        (EndpointAuthArg::None, Some(_)) => bail!("--secret needs --auth bearer or api-key"),
        (EndpointAuthArg::Bearer, Some(secret)) => EndpointAuth::Bearer { secret },
        (EndpointAuthArg::ApiKey, Some(secret)) => EndpointAuth::ApiKey { secret },
        (_, None) => bail!(
            "--auth bearer / api-key needs --secret env:NAME | file:PATH | keychain:SERVICE/ACCOUNT"
        ),
    };
    let mut headers = BTreeMap::new();
    for pair in args.headers {
        let Some((name, value)) = pair.split_once('=') else {
            bail!("--header expects NAME=VALUE, got `{pair}`");
        };
        headers.insert(name.trim().into(), value.to_owned());
    }
    Ok(EndpointProfile {
        id: id.unwrap_or_default(),
        name: args.name.into(),
        api: match args.api {
            EndpointApiArg::Anthropic => EndpointApi::Anthropic,
            EndpointApiArg::OpenaiResponses => EndpointApi::OpenAiResponses,
            EndpointApiArg::OpenaiChat => EndpointApi::OpenAiChat,
            EndpointApiArg::Gemini => EndpointApi::Gemini,
        },
        base_url: args.url,
        auth,
        headers,
        model_map: BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: match args.via {
            EndpointViaArg::Gateway => EndpointVia::Gateway,
            EndpointViaArg::Direct => EndpointVia::Direct,
        },
    })
}

fn profile_index(all: &[EndpointInfo], text: &str) -> Option<usize> {
    let by_id = text.parse::<EndpointId>().ok();
    all.iter()
        .position(|info| Some(info.profile.id) == by_id || info.profile.name == text)
}

async fn find(client: &Client, text: &str) -> Result<Option<EndpointInfo>> {
    let mut all = client.list_endpoints().await.context("list endpoints")?;
    Ok(profile_index(&all, text).map(|index| all.swap_remove(index)))
}

fn missing_profile(text: &str) -> anyhow::Error {
    anyhow::anyhow!("no endpoint profile named or numbered `{text}` (see `fleet endpoint list`)")
}

async fn resolve(client: &Client, text: &str) -> Result<EndpointProfile> {
    find(client, text)
        .await?
        .map(|info| info.profile)
        .ok_or_else(|| missing_profile(text))
}

fn same_proxy_url(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let (Ok(left), Ok(right)) = (left.parse::<http::Uri>(), right.parse::<http::Uri>()) else {
        return false;
    };
    let default_port = match left.scheme_str() {
        Some("http") => 80,
        Some("https") => 443,
        _ => return false,
    };
    left.scheme() == right.scheme()
        && left
            .host()
            .zip(right.host())
            .is_some_and(|(left, right)| left.eq_ignore_ascii_case(right))
        && left.port_u16().unwrap_or(default_port) == right.port_u16().unwrap_or(default_port)
        && left.path_and_query() == right.path_and_query()
}

/// Resolve the selected profile and its disclosure without writing to stderr.
pub(crate) async fn resolve_route(
    client: &Client,
    text: &str,
) -> Result<(EndpointId, Option<Cow<'static, str>>)> {
    let all = client.list_endpoints().await.context("list endpoints")?;
    let info = &all[profile_index(&all, text).ok_or_else(|| missing_profile(text))?];
    let warning = (info.profile.api == EndpointApi::Gemini).then(|| {
        let url = info.profile.base_url.trim_end_matches('/');
        let configured_proxy = all.iter().any(|other| {
            if other.connection.is_none() {
                return false;
            }
            let base = other.profile.base_url.trim_end_matches('/');
            let proxy_url = match other.profile.api {
                EndpointApi::OpenAiChat | EndpointApi::OpenAiResponses => {
                    base.strip_suffix("/v1").unwrap_or(base)
                }
                _ => base,
            };
            same_proxy_url(proxy_url, url)
        });
        if configured_proxy {
            Cow::Owned(format!(
                "{GOOGLE_ACCOUNT_RISK_NOTICE} The selected Gemini profile points at a configured CLIProxyAPI URL."
            ))
        } else {
            Cow::Borrowed(GOOGLE_ACCOUNT_RISK_NOTICE)
        }
    });
    Ok((info.profile.id, warning))
}

/// Resolve the profile selected for a session and disclose any Gemini account risk.
pub(crate) async fn pick_route(client: &Client, text: &str) -> Result<EndpointId> {
    let (id, warning) = resolve_route(client, text).await?;
    if let Some(warning) = warning {
        note(&warning);
    }
    Ok(id)
}

/// Resolve the daemon's default disclosure without pinning a route in the create request.
pub(crate) async fn default_route_notice(
    client: &Client,
    harness: &HarnessRef,
) -> Option<&'static str> {
    if harness.kind != HarnessKind::Acp
        || !matches!(harness.agent.as_deref(), None | Some("antigravity"))
    {
        return None;
    }
    let Ok(profiles) = client.list_endpoints().await else {
        return Some(GOOGLE_ACCOUNT_RISK_NOTICE);
    };
    if let Some(default) = profiles
        .iter()
        .find(|info| info.default_for_agents.contains(harness))
    {
        return (default.profile.api == EndpointApi::Gemini).then_some(GOOGLE_ACCOUNT_RISK_NOTICE);
    }
    let has_named_gemini_default = profiles.iter().any(|info| {
        info.profile.api == EndpointApi::Gemini
            && info.default_for_agents.iter().any(|route| {
                route.kind == HarnessKind::Acp && route.agent.as_deref() == Some("antigravity")
            })
    });
    if harness.agent.is_some() || !has_named_gemini_default {
        return None;
    }
    let other_default = client.list_harnesses().await.is_ok_and(|harnesses| {
        harnesses.iter().any(|info| {
            info.kind == HarnessKind::Acp
                && info
                    .default_agent
                    .as_deref()
                    .is_some_and(|agent| agent != "antigravity")
        })
    });
    (!other_default).then_some(GOOGLE_ACCOUNT_RISK_NOTICE)
}

pub(crate) fn print_route(ctx: &Ctx, id: SessionId, route: Option<&SessionRoute>) -> Result<()> {
    if ctx.json {
        json(&route)?;
        return Ok(());
    }
    let Some(r) = route else {
        line(&format!("session {id} has no live gateway route"))?;
        return Ok(());
    };
    line(&format!(
        "endpoint {}{}",
        r.name,
        r.connection
            .as_ref()
            .map_or(String::new(), |c| format!(" (account proxy `{c}`)"))
    ))?;
    line(&format!(
        "requests {}  in-flight {}  2xx {}  4xx {}  5xx {}  upstream errors {}  key rejections {}",
        r.requests,
        r.in_flight,
        r.success,
        r.client_errors,
        r.server_errors,
        r.upstream_errors,
        r.credential_rejections
    ))?;
    if let Some(version) = &r.cpa_version {
        line(&format!("proxy version {version}"))?;
    }
    for a in &r.attribution {
        if let Some(value) = &a.last_value {
            line(&format!("{}: {value} (x{})", a.header, a.count))?;
        }
    }
    for account in &r.accounts {
        line(&format!(
            "account {}  {} responses{}",
            account.auth_index,
            account.responses,
            if account.current { "  (current)" } else { "" }
        ))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_protocol::RouteAttribution;

    fn test(ok: bool, status: Option<u16>) -> EndpointTest {
        EndpointTest {
            endpoint: EndpointId::new(),
            name: "cpa-claude".into(),
            via: EndpointVia::Gateway,
            path: "/v1/models".to_owned(),
            ok,
            status,
            elapsed_ms: 12,
            attribution: Vec::new(),
            error: None,
            failure: None,
            models: Vec::new(),
            models_total: 0,
            proxy_version: None,
        }
    }

    #[test]
    fn a_success_shows_the_version_and_the_first_models() {
        let mut t = test(true, Some(200));
        t.proxy_version = Some("8.0.27".to_owned());
        t.models = (0..8).map(|i| format!("m{i}")).collect();
        t.models_total = 80;
        t.attribution = vec![RouteAttribution {
            header: "x-cpa-trace-id".to_owned(),
            last_value: Some("1-2-3".to_owned()),
            count: 1,
        }];
        assert_eq!(
            test_lines(&t),
            [
                "cpa-claude GET /v1/models: ok (200) in 12 ms",
                "  proxy version 8.0.27",
                "  models: 80 (m0, m1, m2, m3, m4, ...)",
                "  x-cpa-trace-id: 1-2-3",
            ]
        );
        t.models.truncate(2);
        t.models_total = 2;
        assert_eq!(test_lines(&t)[2], "  models: 2 (m0, m1)");
    }

    #[test]
    fn a_failure_ends_with_a_hint_and_an_old_daemon_prints_as_before() {
        let mut t = test(false, Some(404));
        t.error = Some("the upstream answered 404".to_owned());
        t.failure = Some(TestFailure::NotFound);
        let lines = test_lines(&t);
        assert_eq!(
            lines[0],
            "cpa-claude GET /v1/models: failed: the upstream answered 404 in 12 ms"
        );
        assert!(lines[1].starts_with("  hint: ") && lines[1].contains("root"));
        // No `failure` (a daemon without `endpoint.details`): no hint.
        t.failure = None;
        assert_eq!(test_lines(&t).len(), 1);
        assert_eq!(
            test_lines(&test(false, Some(502)))[0],
            "cpa-claude GET /v1/models: answered 502 in 12 ms"
        );
    }
}
