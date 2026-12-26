//! Turning a [`SessionSpec`] into the `claude` command line and environment.
//!
//! Flag choices follow `docs/research/claude-stream-json-protocol.md` §1 and
//! §11.2. Values that can start with `-` (ids, prompts, models) use the
//! `--flag=value` form so they can never be parsed as another flag.

#[cfg(any(windows, test))]
use std::ffi::OsStr;
use std::ffi::OsString;
#[cfg(any(windows, test))]
use std::path::Path;

use fleet_core::model::PermissionMode;
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV};
use fleet_harness::endpoint::claude_env;
use fleet_harness::tools::FLEET_MCP_SERVER_NAME;
use fleet_harness::{
    EnvInherit, HarnessError, McpServerSpec, McpTransport, ResumeMode, SessionSpec,
};
use fleet_proc::{EnvPolicy, SAFE_ENV_ALLOWLIST};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::catalog::EFFORT_LEVELS;
use crate::config::ClaudeConfig;

const MAX_ARG_BYTES: usize = 100 * 1024;

/// Windows `CreateProcessW` caps the full UTF-16 command line at 32,767 code
/// units. Spill `--mcp-config` to a private session file once the planned
/// command line exceeds 24 KiB UTF-16 code units, and fail closed past 28 KiB.
#[cfg(windows)]
pub(crate) const WINDOWS_MCP_FILE_THRESHOLD_UTF16: usize = 24 * 1024;
#[cfg(any(windows, test))]
pub(crate) const WINDOWS_CMDLINE_MAX_UTF16: usize = 28 * 1024;

/// Asks for readable thinking (see [`plan`]).
const THINKING_DISPLAY_ARG: &str = "--thinking-display=summarized";

/// Variable names (beyond [`SAFE_ENV_ALLOWLIST`]) a `claude` child needs to
/// authenticate and reach the network behind a corporate proxy or TLS
/// interceptor.
///
/// - proxies (`HTTP(S)_PROXY`, `ALL_PROXY`, `NO_PROXY`, both cases): without
///   them the API is unreachable on proxied networks;
/// - CA bundles (`SSL_CERT_FILE`, `SSL_CERT_DIR`, `NODE_EXTRA_CA_CERTS`): TLS
///   interception setups fail certificate verification without them;
/// - XDG base directories: locate user-level config/cache the CLI shares with
///   other tools.
///
/// Deliberately absent: other providers' credentials (`AWS_*`, `GOOGLE_*`,
/// `OPENAI_*`), `SSH_AUTH_SOCK`, and code-injection vectors such as
/// `NODE_OPTIONS`. Bedrock/Vertex users add theirs with
/// [`EnvInherit::MinimalPlus`].
const CLAUDE_ENV_NAMES: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
];

/// Baseline Windows process environment variables required by Node.js, TLS,
/// and Win32 runtime lookups when launching under [`EnvInherit::Minimal`].
#[cfg(windows)]
const WINDOWS_ENV_NAMES: &[&str] = &[
    "SYSTEMROOT",
    "SYSTEMDRIVE",
    "COMSPEC",
    "WINDIR",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "PATHEXT",
    "OS",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
];

/// Baseline Windows environment variables that a managed MCP server may not
/// strip from the child environment.
#[cfg(windows)]
const WINDOWS_PROTECTED_ENV_NAMES: &[&str] = &[
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "PATHEXT",
    "SYSTEMDRIVE",
];

/// Name prefixes `claude` itself reads: `ANTHROPIC_*` (API key, auth token,
/// base URL, model overrides) and `CLAUDE_*` (`CLAUDE_CONFIG_DIR`,
/// `CLAUDE_CODE_OAUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`, ...).
const CLAUDE_ENV_PREFIXES: &[&str] = &["ANTHROPIC_", "CLAUDE_"];

#[cfg(windows)]
fn win_env_key_os(name: &OsStr) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt as _;

    let units: Vec<u16> = name.encode_wide().collect();
    let mut folded = Vec::with_capacity(units.len());
    let mut buf = [0u16; 2];
    for decoded in char::decode_utf16(units) {
        match decoded {
            Ok(ch) => {
                for upper in ch.to_uppercase() {
                    folded.extend_from_slice(upper.encode_utf16(&mut buf));
                }
            }
            Err(unpaired) => folded.push(unpaired.unpaired_surrogate()),
        }
    }
    folded
}

#[cfg(windows)]
fn win_env_key_str(name: &str) -> Vec<u16> {
    let mut folded = Vec::with_capacity(name.len());
    let mut buf = [0u16; 2];
    for ch in name.chars() {
        for upper in ch.to_uppercase() {
            folded.extend_from_slice(upper.encode_utf16(&mut buf));
        }
    }
    folded
}

#[cfg(windows)]
pub(crate) fn win_env_eq(a: &str, b: &str) -> bool {
    win_env_key_str(a) == win_env_key_str(b)
}

/// Filters a Windows environment allowlist by removing any entry matching
/// `removals` under Unicode uppercase folding.
#[cfg(windows)]
pub(crate) fn filter_windows_allowlist<'a>(
    names: Vec<OsString>,
    removals: impl IntoIterator<Item = &'a str>,
) -> Vec<OsString> {
    let removed_keys: Vec<Vec<u16>> = removals.into_iter().map(win_env_key_str).collect();
    if removed_keys.is_empty() {
        return names;
    }
    names
        .into_iter()
        .filter(|name| {
            let key = win_env_key_os(name);
            !removed_keys.contains(&key)
        })
        .collect()
}

/// Base environment policy for a spawn, from the session's
/// [`EnvInherit`]; fleet's own edits are applied on top.
pub(crate) fn env_policy(inherit: &EnvInherit) -> EnvPolicy {
    match inherit {
        EnvInherit::All => EnvPolicy::inherit(),
        EnvInherit::Minimal => EnvPolicy::allowlist(minimal_env_names()),
        EnvInherit::MinimalPlus(extra) => EnvPolicy::allowlist(minimal_names(
            std::env::vars_os().map(|(name, _)| name),
            extra,
        )),
    }
}

pub(crate) fn minimal_env_names() -> Vec<OsString> {
    minimal_names(std::env::vars_os().map(|(name, _)| name), &[])
}

/// The variable names the minimal policy copies, given the names present in
/// the daemon's environment.
fn minimal_names(present: impl Iterator<Item = OsString>, extra: &[String]) -> Vec<OsString> {
    let mut allowed: Vec<OsString> = SAFE_ENV_ALLOWLIST
        .iter()
        .chain(CLAUDE_ENV_NAMES)
        .map(OsString::from)
        .chain(extra.iter().map(OsString::from))
        .collect();
    #[cfg(windows)]
    {
        allowed.extend(WINDOWS_ENV_NAMES.iter().map(OsString::from));
        let folded_prefixes: Vec<Vec<u16>> = CLAUDE_ENV_PREFIXES
            .iter()
            .map(|p| win_env_key_str(p))
            .collect();
        allowed.extend(present.filter(|name| {
            let key = win_env_key_os(name);
            folded_prefixes.iter().any(|prefix| key.starts_with(prefix))
        }));
    }
    #[cfg(not(windows))]
    allowed.extend(present.filter(|name| {
        let name = name.to_string_lossy();
        CLAUDE_ENV_PREFIXES.iter().any(|p| name.starts_with(p))
    }));
    allowed
}

/// Windows `--mcp-config` payload spilled out of inline argv into a private
/// session-scoped file created before spawn.
#[cfg(windows)]
pub(crate) struct SpilledMcpConfig {
    pub(crate) insert_at: usize,
    pub(crate) json: String,
}

/// Everything needed to spawn and drive one `claude` process.
pub(crate) struct Launch {
    /// Arguments after the program name.
    pub(crate) args: Vec<OsString>,
    /// Environment edits (`None` = remove), applied after the base policy.
    pub(crate) env: Vec<(String, Option<String>)>,
    /// Session id the process runs under (known up front for new and forked
    /// sessions via `--session-id`, equal to the resume id otherwise).
    pub(crate) session_id: String,
    /// Whether `total_cost_usd` starts at zero (new session). For resumed and
    /// forked sessions the baseline is unknown until the first result.
    pub(crate) fresh: bool,
    /// Whether the process may be switched to bypass-permissions mode later.
    pub(crate) allow_full_access: bool,
    /// On Windows, large `--mcp-config` JSON payloads spill out of the command
    /// line into a private session-scoped file created before spawn.
    #[cfg(windows)]
    pub(crate) mcp_config_file: Option<SpilledMcpConfig>,
}

impl std::fmt::Debug for Launch {
    /// Shows environment variable *names* only: values can be credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let env_keys: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        let mut s = f.debug_struct("Launch");
        s.field("args", &self.args)
            .field("env_keys", &env_keys)
            .field("session_id", &self.session_id)
            .field("fresh", &self.fresh)
            .field("allow_full_access", &self.allow_full_access);
        #[cfg(windows)]
        s.field("mcp_config_file", &self.mcp_config_file.is_some());
        s.finish()
    }
}

/// The `--permission-mode` value for a fleet mode.
///
/// `FullAccess` maps to `bypassPermissions`, which the CLI only honours when
/// launched with `--allow-dangerously-skip-permissions`; fleet passes that
/// flag **only** for sessions created in `FullAccess`, so full access can
/// never be reached by a later `set_permission_mode` on a session that
/// started more restricted. `--dangerously-skip-permissions` is never used.
pub(crate) const fn permission_mode_arg(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Ask => "default",
        PermissionMode::AcceptEdits => "acceptEdits",
        PermissionMode::Plan => "plan",
        PermissionMode::FullAccess => "bypassPermissions",
    }
}

/// The fleet mode for a CLI `permissionMode` value, if there is one
/// (`dontAsk` and `auto` have no fleet equivalent).
pub(crate) fn permission_mode_from_arg(arg: &str) -> Option<PermissionMode> {
    match arg {
        "default" => Some(PermissionMode::Ask),
        "acceptEdits" => Some(PermissionMode::AcceptEdits),
        "plan" => Some(PermissionMode::Plan),
        "bypassPermissions" => Some(PermissionMode::FullAccess),
        _ => None,
    }
}

/// Builds the launch plan for `spec`.
pub(crate) fn plan(cfg: &ClaudeConfig, spec: &SessionSpec) -> Result<Launch, HarnessError> {
    let mut args: Vec<OsString> = Vec::with_capacity(24);
    let mut push = |s: &str| args.push(OsString::from(s));

    push("--output-format");
    push("stream-json");
    push("--verbose");
    push("--input-format");
    push("stream-json");
    push("--permission-prompt-tool");
    push("stdio");
    if cfg.partial_messages {
        push("--include-partial-messages");
    }
    // Opus 4.7 and later default to "omitted": thinking blocks then carry only
    // a signature and every reasoning item is empty. "summarized" returns the
    // API's thinking summary as `thinking_delta`s. Thinking tokens are billed
    // the same either way (verified against 2.1.316; hidden from `--help`,
    // which is how both Agent SDKs pass `thinking.display`).
    push(THINKING_DISPLAY_ARG);
    push(&cfg.setting_sources_arg(spec.setting_sources));
    if cfg.strict_mcp_config {
        push("--strict-mcp-config");
    }
    if spec.native_subagents.disabled(cfg.disable_native_subagents) {
        push("--disallowedTools=Agent,Task,Workflow");
    }

    let model = spec
        .endpoint
        .as_ref()
        .and_then(|e| e.model_override.as_deref())
        .or(spec.model.as_deref());
    if let Some(model) = model {
        push(&format!("--model={model}"));
    }

    push(&format!(
        "--permission-mode={}",
        permission_mode_arg(spec.permission_mode)
    ));
    let allow_full_access = spec.permission_mode == PermissionMode::FullAccess;
    if allow_full_access {
        push("--allow-dangerously-skip-permissions");
    }

    let resume = spec.resume.as_ref().and_then(|r| r.id.as_deref());
    let (session_id, fresh) = match (resume, &spec.resume_mode) {
        (None, ResumeMode::Continue) => {
            let id = Uuid::now_v7().to_string();
            push(&format!("--session-id={id}"));
            (id, true)
        }
        (None, ResumeMode::Fork { .. }) => {
            return Err(HarnessError::Protocol(
                "fork requires a conversation to resume".to_owned(),
            ));
        }
        (Some(id), ResumeMode::Continue) => {
            push(&format!("--resume={id}"));
            (id.to_owned(), false)
        }
        (Some(id), ResumeMode::Fork { at }) => {
            push(&format!("--resume={id}"));
            if let Some(at) = at {
                if at.is_empty() {
                    return Err(HarnessError::Protocol(
                        "fork point is an empty message uuid".to_owned(),
                    ));
                }
                push(&format!("--resume-session-at={at}"));
            }
            // `--session-id` together with `--resume` is accepted only with
            // `--fork-session`; minting the id up front keeps `native_ref()`
            // valid before the first turn.
            let new_id = spec.session.as_uuid().to_string();
            push("--fork-session");
            push(&format!("--session-id={new_id}"));
            (new_id, false)
        }
    };

    if let Some(effort) = spec.reasoning_effort.as_deref() {
        if EFFORT_LEVELS.contains(&effort) {
            push(&format!("--effort={effort}"));
        } else {
            tracing::warn!(
                session = %spec.session,
                effort,
                "ignoring reasoning effort: claude accepts {EFFORT_LEVELS:?}"
            );
        }
    }

    let (mcp_json, mcp_env) = mcp_config(&spec.mcp_servers);
    if let Some(json) = &mcp_json
        && json.len() > MAX_ARG_BYTES
    {
        return Err(HarnessError::Protocol(format!(
            "MCP server config is {} bytes; the command-line limit is {MAX_ARG_BYTES}",
            json.len()
        )));
    }

    let mut tail_args: Vec<OsString> =
        Vec::with_capacity(spec.plugin_roots.len() * 2 + cfg.extra_args.len());
    for root in &spec.plugin_roots {
        tail_args.push(OsString::from("--plugin-dir"));
        tail_args.push(root.clone().into_os_string());
    }
    tail_args.extend(cfg.extra_args.iter().cloned());

    #[cfg(windows)]
    let mcp_config_file = if let Some(json) = mcp_json {
        let inline_flag = OsString::from(format!("--mcp-config={json}"));
        let inline_len = windows_cmdline_utf16_len(&cfg.binary, &args)
            .saturating_add(1)
            .saturating_add(quoted_utf16_len(&inline_flag))
            .saturating_add(
                tail_args
                    .iter()
                    .map(|a| 1usize.saturating_add(quoted_utf16_len(a)))
                    .sum::<usize>(),
            );
        if inline_len > WINDOWS_MCP_FILE_THRESHOLD_UTF16 {
            Some(SpilledMcpConfig {
                insert_at: args.len(),
                json,
            })
        } else {
            args.push(inline_flag);
            None
        }
    } else {
        None
    };

    #[cfg(not(windows))]
    if let Some(json) = mcp_json {
        args.push(OsString::from(format!("--mcp-config={json}")));
    }

    args.extend(tail_args);

    #[cfg(windows)]
    check_windows_cmdline_limit(&cfg.binary, &args)?;

    let mut env = env_edits(cfg, spec, mcp_env);
    let excluded = spec.managed_mcp_env_names.as_deref().ok_or_else(|| {
        HarnessError::Unavailable("The managed stdio MCP server is unavailable.".into())
    })?;
    let conflicts_with_env = env.iter().any(|(name, value)| {
        value.is_some()
            && excluded.iter().any(|ex| {
                #[cfg(windows)]
                {
                    win_env_eq(name, ex)
                }
                #[cfg(not(windows))]
                {
                    name == ex
                }
            })
    });
    if conflicts_with_env
        || excluded
            .iter()
            .any(|name| is_protected_managed_mcp_env(name))
    {
        return Err(HarnessError::Unavailable(
            "Choose a different environment reference for this managed MCP server.".into(),
        ));
    }
    env.extend(excluded.iter().cloned().map(|name| (name, None)));
    Ok(Launch {
        args,
        env,
        session_id,
        fresh,
        allow_full_access,
        #[cfg(windows)]
        mcp_config_file,
    })
}

fn is_protected_managed_mcp_env(name: &str) -> bool {
    const CORE_PROTECTED: &[&str] = &[
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "CLAUDE_CONFIG_DIR",
        "PATH",
        "HOME",
    ];
    #[cfg(windows)]
    {
        CORE_PROTECTED
            .iter()
            .chain(WINDOWS_PROTECTED_ENV_NAMES)
            .any(|protected| win_env_eq(name, protected))
    }
    #[cfg(not(windows))]
    {
        CORE_PROTECTED.contains(&name)
    }
}

/// Computes the UTF-16 code-unit length of a single Win32 `CommandLineToArgvW`
/// quoted argument.
#[cfg(any(windows, test))]
fn quoted_utf16_len(arg: &OsStr) -> usize {
    #[cfg(windows)]
    let units: Vec<u16> = {
        use std::os::windows::ffi::OsStrExt as _;
        arg.encode_wide().collect()
    };
    #[cfg(not(windows))]
    let units: Vec<u16> = arg.to_string_lossy().encode_utf16().collect();

    let needs_quotes = units.is_empty()
        || units
            .iter()
            .any(|&u| u == u16::from(b' ') || u == u16::from(b'\t') || u == u16::from(b'"'));
    if !needs_quotes {
        return units.len();
    }
    let mut len = 2usize;
    let mut backslashes = 0usize;
    for &u in &units {
        if u == u16::from(b'\\') {
            backslashes += 1;
        } else if u == u16::from(b'"') {
            len = len.saturating_add(backslashes * 2 + 2);
            backslashes = 0;
        } else {
            len = len.saturating_add(backslashes + 1);
            backslashes = 0;
        }
    }
    len.saturating_add(backslashes * 2)
}

/// Estimates the full Windows `CreateProcessW` UTF-16 command line length
/// (including spaces between arguments and the trailing NUL).
#[cfg(any(windows, test))]
pub(crate) fn windows_cmdline_utf16_len(program: &Path, args: &[OsString]) -> usize {
    let mut total = quoted_utf16_len(program.as_os_str());
    for arg in args {
        total = total
            .saturating_add(1)
            .saturating_add(quoted_utf16_len(arg));
    }
    total.saturating_add(1)
}

/// Enforces the conservative Windows UTF-16 command-line ceiling
/// (`WINDOWS_CMDLINE_MAX_UTF16`) well below Win32's 32,767 code-unit cap.
#[cfg(any(windows, test))]
pub(crate) fn check_windows_cmdline_limit(
    program: &Path,
    args: &[OsString],
) -> Result<(), HarnessError> {
    let len = windows_cmdline_utf16_len(program, args);
    if len > WINDOWS_CMDLINE_MAX_UTF16 {
        return Err(HarnessError::Protocol(format!(
            "claude command line is {len} UTF-16 code units; the Windows limit is {WINDOWS_CMDLINE_MAX_UTF16}"
        )));
    }
    Ok(())
}

/// The `--mcp-config` JSON for the extra MCP servers, and the environment
/// variables that carry their secrets.
///
/// Server secrets (stdio `env`, HTTP `headers`, and the URL, whose path may
/// hold a token) never appear on the command line, where any local user can
/// read them: the JSON holds `${FLEET_MCP_<n>_...}` references and the values
/// travel in the child's environment. The CLI expands `${VAR}` in `env`,
/// `url` and `headers` of `--mcp-config` strings (verified against 2.1.316).
///
/// The in-band `fleet` server is registered through `initialize`, not here,
/// so the name is reserved; a server reusing it, or an earlier server's name,
/// is skipped with a warning.
fn mcp_config(servers: &[McpServerSpec]) -> (Option<String>, Vec<(String, String)>) {
    let mut config = Map::new();
    let mut env = Vec::new();
    for (n, server) in servers.iter().enumerate() {
        if server.name.as_str() == FLEET_MCP_SERVER_NAME
            || config.contains_key(server.name.as_str())
        {
            tracing::warn!(server = %server.name, "skipping MCP server with a reserved or duplicate name");
            continue;
        }
        let mut var = |tag: &str, value: &str| {
            let name = format!("FLEET_MCP_{n}_{tag}");
            env.push((name.clone(), value.to_owned()));
            format!("${{{name}}}")
        };
        let entry = match &server.transport {
            McpTransport::Stdio {
                command,
                args,
                env: server_env,
            } => {
                let vars: Map<String, Value> = server_env
                    .iter()
                    .enumerate()
                    .map(|(k, (name, value))| {
                        (name.clone(), Value::from(var(&format!("E{k}"), value)))
                    })
                    .collect();
                json!({"type": "stdio", "command": command, "args": args, "env": vars})
            }
            McpTransport::Http { url, headers } => {
                let url = var("URL", url);
                let headers: Map<String, Value> = headers
                    .iter()
                    .enumerate()
                    .map(|(k, (name, value))| {
                        (name.clone(), Value::from(var(&format!("H{k}"), value)))
                    })
                    .collect();
                json!({"type": "http", "url": url, "headers": headers})
            }
        };
        config.insert(server.name.to_string(), entry);
    }
    if config.is_empty() {
        return (None, Vec::new());
    }
    let json = json!({ "mcpServers": config }).to_string();
    (Some(json), env)
}

/// Environment edits in application order; later entries win.
fn env_edits(
    cfg: &ClaudeConfig,
    spec: &SessionSpec,
    mcp_env: Vec<(String, String)>,
) -> Vec<(String, Option<String>)> {
    let mut env: Vec<(String, Option<String>)> = vec![
        // The SDKs strip this so the child does not believe it runs inside
        // another Claude Code instance.
        ("CLAUDECODE".into(), None),
        (
            "CLAUDE_CODE_ENTRYPOINT".into(),
            Some(cfg.entrypoint.clone()),
        ),
        // Makes the CLI emit `session_state_changed` (running/idle/...).
        (
            "CLAUDE_CODE_SDK_READS_SESSION_STATE".into(),
            Some("1".into()),
        ),
        ("PWD".into(), Some(spec.cwd.to_string_lossy().into_owned())),
    ];
    if let Some(endpoint) = &spec.endpoint {
        env.extend(claude_env(endpoint));
    }
    // Before `spec.env`, so a caller can still override.
    env.extend(mcp_env.into_iter().map(|(k, v)| (k, Some(v))));
    env.extend(spec.env.iter().cloned());
    env.push((SESSION_ID_ENV.into(), Some(spec.session.to_string())));
    if let Some(credential) = &spec.credential {
        env.push((
            SESSION_CREDENTIAL_ENV.into(),
            Some(credential.to_env_value()),
        ));
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::SessionId;
    use fleet_core::model::{HarnessKind, NativeRef};

    fn spec() -> SessionSpec {
        SessionSpec::new(SessionId::new(), HarnessKind::Claude, "/work".into())
    }

    fn argv(l: &Launch) -> Vec<String> {
        l.args
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn new_session_argv_is_the_researched_minimum() {
        let launch = plan(&ClaudeConfig::default(), &spec()).unwrap();
        let args = argv(&launch);
        let id = &launch.session_id;
        assert_eq!(
            args,
            [
                "--output-format",
                "stream-json",
                "--verbose",
                "--input-format",
                "stream-json",
                "--permission-prompt-tool",
                "stdio",
                "--include-partial-messages",
                // Readable thinking: without it Opus reasoning items are empty.
                "--thinking-display=summarized",
                "--setting-sources=",
                "--strict-mcp-config",
                "--disallowedTools=Agent,Task,Workflow",
                "--permission-mode=default",
                &format!("--session-id={id}"),
            ]
        );
        assert!(launch.fresh);
        assert!(Uuid::parse_str(id).is_ok());
    }

    #[test]
    fn native_subagent_deny_list_respects_the_session_override() {
        use fleet_harness::NativeSubagents::{Disabled, HarnessDefault, Unrestricted};
        let disabled = ClaudeConfig {
            disable_native_subagents: true,
            ..ClaudeConfig::default()
        };
        let defaults = ClaudeConfig::default();
        let mut session = spec();
        for (config, choice, denied) in [
            (&defaults, HarnessDefault, false),
            (&defaults, Disabled, true),
            (&disabled, HarnessDefault, true),
            (&disabled, Unrestricted, false),
        ] {
            session.native_subagents = choice;
            let args = argv(&plan(config, &session).unwrap());
            let deny = args.iter().find(|arg| arg.starts_with("--disallowedTools"));
            assert_eq!(
                deny.map(String::as_str),
                denied.then_some("--disallowedTools=Agent,Task,Workflow")
            );
        }
    }

    #[test]
    fn resume_fork_and_resume_at() {
        let mut s = spec();
        s.resume = Some(NativeRef {
            id: Some("abc".into()),
            extra: serde_json::Value::Null,
        });
        let l = plan(&ClaudeConfig::default(), &s).unwrap();
        let a = argv(&l);
        assert!(a.contains(&"--resume=abc".to_owned()));
        assert!(!a.iter().any(|x| x.starts_with("--session-id")));
        assert_eq!(l.session_id, "abc");
        assert!(!l.fresh);

        s.resume_mode = ResumeMode::Fork {
            at: Some("entry-1".into()),
        };
        let l = plan(&ClaudeConfig::default(), &s).unwrap();
        let a = argv(&l);
        assert!(a.contains(&"--resume=abc".to_owned()));
        assert!(a.contains(&"--resume-session-at=entry-1".to_owned()));
        assert!(a.contains(&"--fork-session".to_owned()));
        assert!(a.contains(&format!("--session-id={}", l.session_id)));
        assert_ne!(l.session_id, "abc");
        assert!(!l.fresh);

        // A fork at the latest point carries no truncation flag.
        s.resume_mode = ResumeMode::Fork { at: None };
        let a = argv(&plan(&ClaudeConfig::default(), &s).unwrap());
        assert!(a.contains(&"--fork-session".to_owned()));
        assert!(!a.iter().any(|x| x.starts_with("--resume-session-at")));

        // The old `NativeRef.extra` fork convention is gone: it is inert.
        s.resume_mode = ResumeMode::Continue;
        s.resume = Some(NativeRef {
            id: Some("abc".into()),
            extra: serde_json::json!({"fork": true, "resume_at": "x"}),
        });
        let a = argv(&plan(&ClaudeConfig::default(), &s).unwrap());
        assert!(!a.contains(&"--fork-session".to_owned()));
        assert!(!a.iter().any(|x| x.starts_with("--resume-session-at")));

        // Forking nothing, or forking at an empty uuid, is refused.
        s.resume = None;
        s.resume_mode = ResumeMode::Fork { at: None };
        assert!(matches!(
            plan(&ClaudeConfig::default(), &s),
            Err(HarnessError::Protocol(_))
        ));
        s.resume = Some(NativeRef {
            id: Some("abc".into()),
            extra: serde_json::Value::Null,
        });
        s.resume_mode = ResumeMode::Fork {
            at: Some(String::new()),
        };
        assert!(plan(&ClaudeConfig::default(), &s).is_err());
    }

    #[test]
    fn endpoint_resume_uses_fresh_environment_and_native_authentication_can_return() {
        use fleet_core::endpoint::{EndpointApi, EndpointCompat};
        use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};

        let mut session = spec();
        session.resume = Some(NativeRef {
            id: Some("conversation".into()),
            extra: Value::Null,
        });
        session.endpoint = Some(ResolvedEndpoint {
            name: "proxy".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:8317/r/session".into(),
            auth: ResolvedAuth::Bearer(Secret::new("route-token")),
            headers: std::collections::BTreeMap::default(),
            compat: EndpointCompat::default(),
            model_override: None,
        });
        let routed = plan(&ClaudeConfig::default(), &session).unwrap();
        assert!(routed.env.contains(&(
            "ANTHROPIC_BASE_URL".into(),
            Some("http://127.0.0.1:8317/r/session".into())
        )));
        assert!(
            routed
                .env
                .contains(&("CLAUDE_CODE_OAUTH_TOKEN".into(), None))
        );
        assert!(
            routed
                .env
                .contains(&("CLAUDE_CODE_USE_FOUNDRY".into(), None))
        );
        session.endpoint = None;
        let native = plan(&ClaudeConfig::default(), &session).unwrap();
        assert_eq!(native.session_id, routed.session_id);
        assert!(argv(&native).contains(&"--resume=conversation".to_owned()));
        // Native auth is inherited afresh; the old route's edits and token
        // never reach this launch and native OAuth is no longer removed.
        for name in [
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_API_KEY",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "CLAUDE_CODE_USE_FOUNDRY",
        ] {
            assert!(!native.env.iter().any(|(key, _)| key == name), "{name}");
        }
        assert!(!format!("{:?}", native.env).contains("route-token"));
    }

    #[test]
    fn reasoning_effort_maps_to_the_effort_flag_and_ignores_unknown_levels() {
        let mut s = spec();
        s.reasoning_effort = Some("high".into());
        assert!(
            argv(&plan(&ClaudeConfig::default(), &s).unwrap())
                .contains(&"--effort=high".to_owned())
        );
        s.reasoning_effort = Some("ludicrous".into());
        assert!(
            !argv(&plan(&ClaudeConfig::default(), &s).unwrap())
                .iter()
                .any(|a| a.starts_with("--effort"))
        );
    }

    #[test]
    fn extra_mcp_servers_go_in_mcp_config_with_secrets_kept_out_of_argv() {
        let mut s = spec();
        s.mcp_servers = vec![
            McpServerSpec {
                name: "docs".into(),
                transport: McpTransport::Http {
                    url: "https://mcp.example/t/SECRETPATH".into(),
                    headers: vec![("Authorization".into(), "Bearer SECRETHDR".into())],
                },
            },
            McpServerSpec {
                name: "local".into(),
                transport: McpTransport::Stdio {
                    command: "npx".into(),
                    args: vec!["-y".into(), "server".into()],
                    env: vec![("TOKEN".into(), "SECRETENV".into())],
                },
            },
            // Reserved and duplicate names are skipped.
            McpServerSpec {
                name: FLEET_MCP_SERVER_NAME.into(),
                transport: McpTransport::Http {
                    url: "http://x".into(),
                    headers: vec![],
                },
            },
            McpServerSpec {
                name: "docs".into(),
                transport: McpTransport::Http {
                    url: "http://y".into(),
                    headers: vec![],
                },
            },
        ];
        let l = plan(&ClaudeConfig::default(), &s).unwrap();
        let a = argv(&l);
        // Alongside `--strict-mcp-config` (the in-band fleet server is
        // registered via `initialize`).
        assert!(a.contains(&"--strict-mcp-config".to_owned()));
        let flag = a.iter().find(|x| x.starts_with("--mcp-config=")).unwrap();
        assert!(!flag.contains("SECRET"), "{flag}");
        let cfg: Value = serde_json::from_str(&flag["--mcp-config=".len()..]).unwrap();
        let servers = cfg["mcpServers"].as_object().unwrap();
        assert_eq!(servers.len(), 2);
        assert_eq!(servers["docs"]["type"], "http");
        assert_eq!(servers["docs"]["url"], "${FLEET_MCP_0_URL}");
        assert_eq!(
            servers["docs"]["headers"]["Authorization"],
            "${FLEET_MCP_0_H0}"
        );
        assert_eq!(servers["local"]["command"], "npx");
        assert_eq!(servers["local"]["args"], json!(["-y", "server"]));
        assert_eq!(servers["local"]["env"]["TOKEN"], "${FLEET_MCP_1_E0}");
        let value = |k: &str| {
            l.env
                .iter()
                .find(|(n, _)| n == k)
                .and_then(|(_, v)| v.clone())
        };
        assert_eq!(
            value("FLEET_MCP_0_URL").as_deref(),
            Some("https://mcp.example/t/SECRETPATH")
        );
        assert_eq!(value("FLEET_MCP_0_H0").as_deref(), Some("Bearer SECRETHDR"));
        assert_eq!(value("FLEET_MCP_1_E0").as_deref(), Some("SECRETENV"));

        // No extra servers: no flag.
        s.mcp_servers.clear();
        assert!(
            !argv(&plan(&ClaudeConfig::default(), &s).unwrap())
                .iter()
                .any(|a| a.starts_with("--mcp-config"))
        );
    }

    #[test]
    fn minimal_env_is_the_safe_set_plus_claude_names_and_prefixes() {
        let present = [
            "PATH",
            "ANTHROPIC_API_KEY",
            "CLAUDE_CONFIG_DIR",
            "HTTPS_PROXY",
            "OPENAI_API_KEY",
            "AWS_SECRET_ACCESS_KEY",
            "FLEETD_TOKEN",
            "NODE_OPTIONS",
        ]
        .map(OsString::from);
        let names = minimal_names(present.into_iter(), &["EXTRA_ONE".to_owned()]);
        let has = |n: &str| names.iter().any(|x| x == n);
        for kept in [
            "PATH",
            "HOME",
            "TMPDIR",
            "HTTPS_PROXY",
            "NO_PROXY",
            "NODE_EXTRA_CA_CERTS",
            "SSL_CERT_FILE",
            "ANTHROPIC_API_KEY",
            "CLAUDE_CONFIG_DIR",
            "EXTRA_ONE",
        ] {
            assert!(has(kept), "{kept} should be inherited");
        }
        for dropped in [
            "OPENAI_API_KEY",
            "AWS_SECRET_ACCESS_KEY",
            "FLEETD_TOKEN",
            "NODE_OPTIONS",
        ] {
            assert!(!has(dropped), "{dropped} must not be inherited");
        }
    }

    #[test]
    fn cli_permission_modes_map_back() {
        for mode in [
            PermissionMode::Ask,
            PermissionMode::AcceptEdits,
            PermissionMode::Plan,
            PermissionMode::FullAccess,
        ] {
            assert_eq!(
                permission_mode_from_arg(permission_mode_arg(mode)),
                Some(mode)
            );
        }
        assert_eq!(permission_mode_from_arg("dontAsk"), None);
        assert_eq!(permission_mode_from_arg("auto"), None);
    }

    #[test]
    fn full_access_is_one_way_and_never_dangerously_skip() {
        let mut s = spec();
        s.permission_mode = PermissionMode::FullAccess;
        let l = plan(&ClaudeConfig::default(), &s).unwrap();
        let a = argv(&l);
        assert!(a.contains(&"--permission-mode=bypassPermissions".to_owned()));
        assert!(a.contains(&"--allow-dangerously-skip-permissions".to_owned()));
        assert!(!a.contains(&"--dangerously-skip-permissions".to_owned()));
        assert!(l.allow_full_access);

        for mode in [
            PermissionMode::Ask,
            PermissionMode::AcceptEdits,
            PermissionMode::Plan,
        ] {
            s.permission_mode = mode;
            let l = plan(&ClaudeConfig::default(), &s).unwrap();
            assert!(!l.allow_full_access);
            assert!(!argv(&l).iter().any(|x| x.contains("skip-permissions")));
        }
    }

    #[test]
    fn full_access_resume_and_fork_keep_bypass_and_allow_flags() {
        let mut s = spec();
        s.permission_mode = PermissionMode::FullAccess;
        for resume in [
            None,
            Some(fleet_core::model::NativeRef {
                id: Some("11111111-1111-4111-8111-111111111111".into()),
                extra: serde_json::Value::Null,
            }),
        ] {
            s.resume = resume;
            let mut modes = vec![ResumeMode::Continue];
            if s.resume.is_some() {
                modes.push(ResumeMode::Fork { at: None });
            }
            for mode in modes {
                s.resume_mode = mode;
                let l = plan(&ClaudeConfig::default(), &s).unwrap();
                let a = argv(&l);
                assert!(a.iter().any(|a| a == "--permission-mode=bypassPermissions"));
                assert!(
                    a.iter()
                        .any(|a| a == "--allow-dangerously-skip-permissions")
                );
                assert!(l.allow_full_access);
            }
        }
    }

    #[test]
    fn the_specs_setting_sources_reach_the_command_line_over_the_config() {
        use fleet_core::setting_sources::{SettingSource, SettingSources};
        let cfg = ClaudeConfig {
            setting_sources: SettingSources::NONE.with(SettingSource::User, true),
            ..ClaudeConfig::default()
        };
        let sources = |s: &SessionSpec| -> Vec<String> {
            argv(&plan(&cfg, s).unwrap())
                .into_iter()
                .filter(|a| a.starts_with("--setting-sources"))
                .collect()
        };
        let mut s = spec();
        assert_eq!(sources(&s), ["--setting-sources=user"], "the config's");
        s.setting_sources = Some("project,local".parse().unwrap());
        assert_eq!(sources(&s), ["--setting-sources=project,local"]);
        s.setting_sources = Some(SettingSources::NONE);
        assert_eq!(sources(&s), ["--setting-sources="], "none is a choice too");
    }

    #[test]
    fn model_prompt_plugins_and_extra_args() {
        let mut s = spec();
        s.model = Some("haiku".into());
        s.system_prompt_append = Some("-be terse".into());
        s.plugin_roots = vec!["/plugins/a".into(), "/plugins/b".into()];
        let cfg = ClaudeConfig {
            extra_args: vec!["--effort".into(), "low".into()],
            ..ClaudeConfig::default()
        };
        let a = argv(&plan(&cfg, &s).unwrap());
        assert!(a.contains(&"--model=haiku".to_owned()));
        assert!(!a.iter().any(|arg| arg.contains("-be terse")));
        let dirs: Vec<_> = a
            .windows(2)
            .filter(|w| w[0] == "--plugin-dir")
            .map(|w| w[1].as_str())
            .collect();
        assert_eq!(dirs, ["/plugins/a", "/plugins/b"]);
        assert_eq!(&a[a.len() - 2..], ["--effort", "low"]);
    }

    #[test]
    fn env_order_lets_spec_override_everything() {
        let mut s = spec();
        s.env = vec![
            ("CLAUDE_CODE_ENTRYPOINT".into(), Some("custom".into())),
            ("DROP".into(), None),
        ];
        let env = plan(&ClaudeConfig::default(), &s).unwrap().env;
        assert_eq!(env[0], ("CLAUDECODE".to_owned(), None));
        let last_entry = env
            .iter()
            .rev()
            .find(|(k, _)| k == "CLAUDE_CODE_ENTRYPOINT")
            .unwrap();
        assert_eq!(last_entry.1.as_deref(), Some("custom"));
        assert!(
            env.iter()
                .any(|(k, v)| k == "PWD" && v.as_deref() == Some("/work"))
        );
        assert!(env.iter().any(|(k, v)| k == "DROP" && v.is_none()));
    }

    #[test]
    fn windows_cmdline_limit_rejects_oversized_argv() {
        let small = vec![OsString::from("--version")];
        assert!(check_windows_cmdline_limit(Path::new("claude.exe"), &small).is_ok());

        let huge = vec![OsString::from("a".repeat(WINDOWS_CMDLINE_MAX_UTF16))];
        assert!(matches!(
            check_windows_cmdline_limit(Path::new("claude.exe"), &huge),
            Err(HarnessError::Protocol(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_large_mcp_config_spills_to_file_and_oversized_argv_fails_closed() {
        let mut s = spec();
        s.plugin_roots = vec![r"C:\plugins\one".into()];
        for i in 0..220 {
            s.mcp_servers.push(McpServerSpec {
                name: format!("server_{i:03}").into(),
                transport: McpTransport::Stdio {
                    command: "node".into(),
                    args: vec![
                        "--experimental-flag".into(),
                        format!("mcp-server-script-{i:03}.mjs"),
                    ],
                    env: vec![("API_TOKEN".into(), format!("token-{i}"))],
                },
            });
        }
        let cfg = ClaudeConfig {
            extra_args: vec!["--effort".into(), "low".into()],
            ..ClaudeConfig::default()
        };
        let planned = plan(&cfg, &s).unwrap();
        let spilled = planned
            .mcp_config_file
            .as_ref()
            .expect("large MCP config spills out of Windows argv");
        assert!(spilled.json.contains("server_000"));
        // Insert slot sits right before `--plugin-dir` and `extra_args`.
        assert_eq!(planned.args[spilled.insert_at], "--plugin-dir");
        assert!(
            !argv(&planned)
                .iter()
                .any(|a| a.starts_with("--mcp-config=")),
            "spilled MCP config must not remain inline in argv"
        );

        let oversized_cfg = ClaudeConfig {
            extra_args: vec![OsString::from("x".repeat(WINDOWS_CMDLINE_MAX_UTF16))],
            ..ClaudeConfig::default()
        };
        assert!(matches!(
            plan(&oversized_cfg, &spec()),
            Err(HarnessError::Protocol(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_env_folding_keeps_baseline_and_rejects_case_variant_exclusions() {
        let present = [
            "Anthropic_Api_Key",
            "claude_config_dir",
            "OPENAI_API_KEY",
            "Path",
        ]
        .map(OsString::from);
        let names = minimal_names(present.into_iter(), &[]);
        for kept in [
            "SYSTEMROOT",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "COMSPEC",
            "TEMP",
            "PATHEXT",
            "Anthropic_Api_Key",
            "claude_config_dir",
        ] {
            assert!(names.iter().any(|n| n == kept), "{kept} should be allowed");
        }
        assert!(!names.iter().any(|n| n == "OPENAI_API_KEY"));

        // Case-insensitive Unicode folding in allowlist filtering.
        let filtered = filter_windows_allowlist(
            vec![
                OsString::from("PATH"),
                OsString::from("Anthropic_Api_Key"),
                OsString::from("custom_\u{00E4}_var"),
            ],
            ["anthropic_api_key", "CUSTOM_\u{00C4}_VAR"],
        );
        assert_eq!(filtered, vec![OsString::from("PATH")]);

        // Managed MCP exclusion rejects case variants of protected and set vars.
        for bad in [
            "path",
            "anthropic_api_key",
            "userprofile",
            "systemroot",
            "claude_code_entrypoint",
        ] {
            let mut s = spec();
            s.managed_mcp_env_names = Some(vec![bad.to_owned()]);
            assert!(
                matches!(
                    plan(&ClaudeConfig::default(), &s),
                    Err(HarnessError::Unavailable(_))
                ),
                "{bad} must be rejected"
            );
        }
    }
}
