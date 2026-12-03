//! `fleet proxy [show]`, `set`, `test` and `rm`: the one account-proxy
//! (`CLIProxyAPI`) connection.

use std::process::ExitCode;

use anyhow::{Result, bail};
use fleet_core::endpoint::SecretRef;
use fleet_core::model::HarnessKind;
use fleet_protocol::{AccountProxy, AccountProxyResult, EndpointSource, ProxyCheck, ProxyFailure};

use crate::cli::{ProxyCommand, ProxySet};
use crate::ctx::Ctx;
use crate::out::{ago, json, line};

/// Model ids spelled out before "... and N more".
const MODELS_SHOWN: usize = 12;

pub(crate) async fn run(ctx: &Ctx, command: Option<ProxyCommand>) -> Result<ExitCode> {
    match command.unwrap_or(ProxyCommand::Show) {
        ProxyCommand::Set(args) => set(ctx, args).await,
        ProxyCommand::Show => show(ctx).await,
        ProxyCommand::Test => test(ctx).await,
        ProxyCommand::Rm => rm(ctx).await,
    }
}

async fn set(ctx: &Ctx, args: ProxySet) -> Result<ExitCode> {
    // Validated before anything is sent (or a daemon is started): a refused
    // value never reaches the daemon, and the error never echoes it.
    let key = args.key_ref.as_deref().map(key_reference).transpose()?;
    let client = ctx.client().await?;
    let result = client.set_account_proxy(args.url.clone(), key).await?;
    if ctx.json {
        json(&result)?;
        return Ok(exit(&result));
    }
    match (&result.check.ok, &result.proxy) {
        (true, Some(proxy)) => {
            line(&format!(
                "saved account proxy `{}`: {}",
                proxy.name, proxy.url
            ))?;
            line(&format!("routes: {}", routes(proxy)))?;
        }
        // The host only: a pasted URL may carry `user:key@`.
        _ => line(&format!("could not connect to {}", host(&args.url)))?,
    }
    for text in check_lines(&result.check, &host(&args.url)) {
        line(&text)?;
    }
    if !result.check.ok {
        line("nothing was saved; the current connection is unchanged")?;
    }
    Ok(exit(&result))
}

async fn show(ctx: &Ctx) -> Result<ExitCode> {
    let proxy = ctx.client().await?.get_account_proxy().await?;
    if ctx.json {
        json(&proxy)?;
    } else if let Some(proxy) = &proxy {
        for text in proxy_lines(proxy) {
            line(&text)?;
        }
    } else {
        line(
            "no account proxy connected (connect one with \
             `fleet proxy set --url URL [--key-ref env:NAME]`)",
        )?;
    }
    Ok(ExitCode::SUCCESS)
}

async fn test(ctx: &Ctx) -> Result<ExitCode> {
    let result = ctx.client().await?.test_account_proxy().await?;
    if ctx.json {
        json(&result)?;
    } else {
        let host = result
            .proxy
            .as_ref()
            .map_or_else(String::new, |p| host(&p.url));
        for text in check_lines(&result.check, &host) {
            line(&text)?;
        }
    }
    Ok(exit(&result))
}

async fn rm(ctx: &Ctx) -> Result<ExitCode> {
    ctx.client().await?.remove_account_proxy().await?;
    if ctx.json {
        json(&serde_json::json!({ "status": "removed" }))?;
    } else {
        line("removed the account proxy connection")?;
    }
    Ok(ExitCode::SUCCESS)
}

fn exit(result: &AccountProxyResult) -> ExitCode {
    if result.check.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// `text` as a secret reference, or an error that does not repeat it (a
/// mistyped value is most likely the key itself).
fn key_reference(text: &str) -> Result<SecretRef> {
    let named = ["env:", "file:", "keychain:"].iter().any(|scheme| {
        text.strip_prefix(scheme)
            .is_some_and(|rest| !rest.trim().is_empty())
    });
    if !named {
        bail!(
            "--key-ref takes a reference such as env:CPA_KEY, file:PATH or \
             keychain:SERVICE/ACCOUNT, never the key itself (the value you gave was not shown)"
        );
    }
    Ok(SecretRef(text.into()))
}

/// The authority of a URL (`host[:port]`), for messages.
fn host(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    authority.rsplit('@').next().unwrap_or(authority).to_owned()
}

fn harness(kind: HarnessKind) -> &'static str {
    match kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "antigravity",
        HarnessKind::Fake => "fake",
    }
}

fn routes(proxy: &AccountProxy) -> String {
    if proxy.routes.is_empty() {
        return "none by default (name an endpoint when starting a session)".to_owned();
    }
    proxy
        .routes
        .iter()
        .map(|kind| harness(*kind))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What `fleet proxy show` prints.
fn proxy_lines(proxy: &AccountProxy) -> Vec<String> {
    let mut lines = vec![
        format!("connection: {}", proxy.name),
        format!("url: {}", proxy.url),
        format!(
            "source: {}",
            match proxy.source {
                EndpointSource::Store => "stored",
                EndpointSource::Config => "config (config.toml; edit it there)",
            }
        ),
        format!(
            "key: {}",
            proxy.key.as_ref().map_or("none", |key| key.0.as_str())
        ),
        format!("routes: {}", routes(proxy)),
    ];
    match &proxy.check {
        Some(check) => lines.extend(check_lines(check, &host(&proxy.url))),
        None => lines.push("check: never (run `fleet proxy test`)".to_owned()),
    }
    lines
}

/// The outcome of a check: result, advice on a failure, version, models.
fn check_lines(check: &ProxyCheck, host: &str) -> Vec<String> {
    let when = format!("{}, {} ms", ago(check.checked_at), check.elapsed_ms);
    let mut lines = Vec::new();
    if check.ok {
        lines.push(format!("check: ok ({when})"));
    } else {
        let kind = check.failure.map_or("failed", failure_name);
        lines.push(format!("check: {kind} ({when})"));
        lines.push(format!("  {}", advice(check.failure, host, check.status)));
        if let Some(message) = &check.message {
            lines.push(format!("  {message}"));
        }
    }
    if let Some(version) = &check.version {
        lines.push(format!("version: {version}"));
    }
    if check.ok || !check.models.is_empty() {
        lines.push(format!("models: {}", check.models.len()));
        if !check.models.is_empty() {
            let shown: Vec<&str> = check
                .models
                .iter()
                .take(MODELS_SHOWN)
                .map(|m| m.id.as_str())
                .collect();
            let more = check.models.len().saturating_sub(MODELS_SHOWN);
            let tail = if more > 0 {
                format!(" ... and {more} more")
            } else {
                String::new()
            };
            lines.push(format!("  {}{tail}", shown.join(", ")));
        }
    }
    lines
}

/// The `snake_case` name of a failure, as `--json` spells it.
const fn failure_name(failure: ProxyFailure) -> &'static str {
    match failure {
        ProxyFailure::BadUrl => "bad_url",
        ProxyFailure::Dns => "dns",
        ProxyFailure::Refused => "refused",
        ProxyFailure::Tls => "tls",
        ProxyFailure::Timeout => "timeout",
        ProxyFailure::NotProxy => "not_proxy",
        ProxyFailure::Unauthorized => "unauthorized",
        ProxyFailure::Blocked => "blocked",
        ProxyFailure::Credentials => "credentials",
        ProxyFailure::ServerError => "server_error",
        ProxyFailure::Other => "other",
    }
}

/// One line on what to do about a failed check.
fn advice(failure: Option<ProxyFailure>, host: &str, status: Option<u16>) -> String {
    match failure.unwrap_or(ProxyFailure::Other) {
        ProxyFailure::BadUrl => "Enter the server address, such as https://proxy.example.com \
             (plain http:// only for this machine)."
            .to_owned(),
        ProxyFailure::Dns => {
            format!("The host name of {host} did not resolve. Check the address.")
        }
        ProxyFailure::Refused => {
            format!("Nothing answered at {host}. Check the address and that the server is running.")
        }
        ProxyFailure::Tls => format!(
            "The TLS handshake with {host} failed. Check the scheme (http/https) and the \
             server's certificate."
        ),
        ProxyFailure::Timeout => format!("{host} did not answer in time."),
        ProxyFailure::NotProxy => {
            format!("{host} answered, but it isn't a CLIProxyAPI server.")
        }
        ProxyFailure::Unauthorized => "That key didn't work. Fleet won't retry it: after 5 wrong \
             keys the server blocks this address for 30 minutes. Fix the key the reference \
             points at, then run `fleet proxy test`."
            .to_owned(),
        ProxyFailure::Blocked => "The server blocked this address after too many wrong keys. \
             Try again in 30 minutes."
            .to_owned(),
        ProxyFailure::Credentials => "The key reference could not be read (check the env var, \
             file or keychain item it names)."
            .to_owned(),
        ProxyFailure::ServerError => {
            let status = status.map_or_else(|| "an error".to_owned(), |s| s.to_string());
            format!("The server answered {status}; it is reachable but failing, check its logs.")
        }
        ProxyFailure::Other => "Something unexpected came back; see the message.".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use fleet_core::Timestamp;
    use fleet_protocol::ProxyModel;

    use super::*;
    use crate::cli::{Cli, Command};

    const ALL: [ProxyFailure; 11] = [
        ProxyFailure::BadUrl,
        ProxyFailure::Dns,
        ProxyFailure::Refused,
        ProxyFailure::Tls,
        ProxyFailure::Timeout,
        ProxyFailure::NotProxy,
        ProxyFailure::Unauthorized,
        ProxyFailure::Blocked,
        ProxyFailure::Credentials,
        ProxyFailure::ServerError,
        ProxyFailure::Other,
    ];

    fn check(ok: bool, models: usize) -> ProxyCheck {
        ProxyCheck {
            ok,
            failure: None,
            status: Some(200),
            version: Some("8.0.27".to_owned()),
            models: (0..models)
                .map(|i| ProxyModel {
                    id: format!("m{i}").into(),
                    owned_by: None,
                })
                .collect(),
            checked_at: Timestamp::now(),
            elapsed_ms: 12,
            message: None,
        }
    }

    #[test]
    fn a_key_ref_must_be_a_reference_and_a_refusal_never_echoes_it() {
        for good in ["env:CPA_KEY", "file:/run/secrets/cpa", "keychain:fleet/cpa"] {
            assert_eq!(key_reference(good).unwrap().0, good);
        }
        for bad in ["sk-abc123", "env:", "file:  ", "keychain:", "ENV:X", ""] {
            let err = key_reference(bad).unwrap_err();
            let shown = format!("{err:#} {err:?}");
            assert!(shown.contains("--key-ref takes a reference"), "{shown}");
        }
        // A value with a payload must not come back (the bare schemes are in
        // the message's own examples).
        for secret in ["sk-abc123", "ENV:X", "token-env:NOPE"] {
            let err = key_reference(secret).unwrap_err();
            let shown = format!("{err:#} {err:?}");
            assert!(!shown.contains(secret), "{secret} leaked: {shown}");
        }
    }

    #[test]
    fn clap_keeps_the_key_ref_as_given_and_proxy_defaults_to_show() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied())).unwrap()
        };
        assert!(matches!(
            parse(&["proxy"]).command,
            Command::Proxy { command: None }
        ));
        let Command::Proxy {
            command: Some(ProxyCommand::Set(set)),
        } = parse(&[
            "proxy",
            "set",
            "--url",
            "http://h",
            "--key-ref",
            "sk-abc123",
        ])
        .command
        else {
            panic!("expected `proxy set`");
        };
        assert_eq!(
            (set.url.as_str(), set.key_ref.as_deref()),
            ("http://h", Some("sk-abc123"))
        );
        // `--url` is required.
        assert!(Cli::try_parse_from(["fleet", "proxy", "set"]).is_err());
    }

    #[test]
    fn every_failure_has_its_own_advice_naming_the_host() {
        let mut seen = std::collections::BTreeSet::new();
        for failure in ALL {
            let text = advice(Some(failure), "proxy.example.com:8317", Some(502));
            assert!(
                seen.insert(text.clone()),
                "{failure:?} repeats another advice"
            );
            if matches!(
                failure,
                ProxyFailure::Dns
                    | ProxyFailure::Refused
                    | ProxyFailure::Tls
                    | ProxyFailure::Timeout
                    | ProxyFailure::NotProxy
            ) {
                assert!(text.contains("proxy.example.com:8317"), "{text}");
            }
        }
        assert!(advice(Some(ProxyFailure::Unauthorized), "h", None).contains("won't retry it"));
        assert!(advice(Some(ProxyFailure::ServerError), "h", Some(502)).contains("502"));
        assert_eq!(
            advice(None, "h", None),
            advice(Some(ProxyFailure::Other), "h", None)
        );
    }

    #[test]
    fn the_host_is_the_urls_authority() {
        assert_eq!(host("https://proxy.example.com/cpa"), "proxy.example.com");
        assert_eq!(host("http://127.0.0.1:8317"), "127.0.0.1:8317");
        assert_eq!(host("proxy.example.com"), "proxy.example.com");
        assert_eq!(host("http://u:p@h:1/x"), "h:1");
    }

    #[test]
    fn models_stop_at_twelve_and_say_how_many_more() {
        let lines = check_lines(&check(true, 15), "h");
        assert!(lines[0].starts_with("check: ok ("), "{lines:?}");
        assert_eq!(lines[1], "version: 8.0.27");
        assert_eq!(lines[2], "models: 15");
        assert_eq!(
            lines[3],
            "  m0, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11 ... and 3 more"
        );
        // Exactly twelve: no tail.
        assert!(!check_lines(&check(true, 12), "h")[3].contains("more"));
    }

    #[test]
    fn a_failed_check_prints_kind_advice_and_message_but_no_model_count() {
        let mut failed = check(false, 0);
        failed.failure = Some(ProxyFailure::Unauthorized);
        failed.version = None;
        failed.message = Some("the server answered 401".to_owned());
        let lines = check_lines(&failed, "h");
        assert!(lines[0].starts_with("check: unauthorized ("), "{lines:?}");
        assert!(lines[1].contains("fleet proxy test"), "{lines:?}");
        assert_eq!(lines[2], "  the server answered 401");
        assert_eq!(lines.len(), 3);
    }

    #[test]
    fn show_lists_connection_key_reference_and_routes() {
        let proxy = AccountProxy {
            name: "cpa".into(),
            url: "http://127.0.0.1:8317".to_owned(),
            key: Some(SecretRef("env:CPA_KEY".into())),
            source: EndpointSource::Store,
            routes: vec![HarnessKind::Claude, HarnessKind::Codex, HarnessKind::Acp],
            check: Some(check(true, 2)),
        };
        let lines = proxy_lines(&proxy);
        assert_eq!(lines[0], "connection: cpa");
        assert_eq!(lines[2], "source: stored");
        assert_eq!(lines[3], "key: env:CPA_KEY");
        assert_eq!(lines[4], "routes: claude, codex, antigravity");
        let bare = AccountProxy {
            key: None,
            check: None,
            routes: Vec::new(),
            source: EndpointSource::Config,
            ..proxy
        };
        let lines = proxy_lines(&bare);
        assert!(lines[2].starts_with("source: config"), "{lines:?}");
        assert_eq!(lines[3], "key: none");
        assert!(lines[5].starts_with("check: never"), "{lines:?}");
    }
}
