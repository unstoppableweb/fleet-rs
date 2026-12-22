//! Translating a resolved endpoint into each harness's native configuration.
//!
//! The daemon resolves an [`EndpointProfile`] once per session into a
//! [`ResolvedEndpoint`]: for gateway routing the base URL is the session's
//! loopback route and the credential is the route token; for direct routing
//! they are the profile's real values. Adapters then apply the translation for
//! their harness. See ARCHITECTURE section 8.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::sync::{Arc, OnceLock};

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::endpoint::{EndpointApi, EndpointCompat};
#[cfg(windows)]
use fleet_core::session_credential::SESSION_ID_ENV;
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
use parking_lot::RwLock;
use sha2::{Digest as _, Sha256};

/// Grow-only environment removal names for gateway authentication in this daemon run.
pub type GatewayEnvNames = Arc<RwLock<BTreeSet<String>>>;

/// A provider's binding to the names owned by one daemon.
#[derive(Debug, Default)]
pub struct GatewayEnvBinding(OnceLock<GatewayEnvNames>);

impl GatewayEnvBinding {
    /// Attaches the policy, refusing to replace a different daemon's policy.
    pub fn bind(&self, names: &GatewayEnvNames) -> Result<(), crate::HarnessError> {
        if Arc::ptr_eq(self.0.get_or_init(|| Arc::clone(names)), names) {
            Ok(())
        } else {
            Err(crate::HarnessError::Unavailable(
                "the driver is already bound to a different environment policy".into(),
            ))
        }
    }

    /// The live set, if the driver is attached to a daemon.
    pub fn get(&self) -> Option<&GatewayEnvNames> {
        self.0.get()
    }

    /// Filters inherited values at OS spawn. Explicit agent and session assignments
    /// replace the inherited value; session edits are applied last in the spawn spec.
    pub fn spawn_session(
        &self,
        supervisor: &fleet_proc::Supervisor,
        spec: fleet_proc::SpawnSpec,
        agent_env: &[(String, String)],
        edits: &[(String, Option<String>)],
    ) -> fleet_proc::Result<fleet_proc::Child> {
        let Some(names) = self.get() else {
            return supervisor.spawn(spec);
        };
        #[cfg(windows)]
        let extra = WINDOWS_ESSENTIAL_ENV_NAMES.iter().copied();
        #[cfg(not(windows))]
        let extra = std::iter::empty::<&str>();
        let assigned: Vec<_> = agent_env
            .iter()
            .map(|(name, _)| name.as_str())
            .chain(
                edits
                    .iter()
                    .filter_map(|(name, value)| value.as_ref().map(|_| name.as_str())),
            )
            .chain(extra)
            .collect();
        supervisor.spawn_with_env_removals(spec, Some(names), &assigned)
    }
}

/// A credential value. `Debug` never prints it.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wraps a credential.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The raw value, for the one place it must be written (env / header).
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// How the harness authenticates to the resolved base URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedAuth {
    /// No credential.
    None,
    /// `Authorization: Bearer`.
    Bearer(Secret),
    /// Provider API-key header.
    ApiKey(Secret),
}

/// Endpoint routing ready to apply to a harness process.
///
/// `Debug` prints header names only (values may carry credentials).
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedEndpoint {
    /// Profile name (for logs and the Codex provider display name).
    pub name: CompactString,
    /// Wire API.
    pub api: EndpointApi,
    /// Base URL the harness should call.
    pub base_url: String,
    /// Credential for that base URL.
    pub auth: ResolvedAuth,
    /// Static headers to send on every request (direct mode only; the gateway
    /// adds its own).
    pub headers: BTreeMap<CompactString, String>,
    /// Compatibility switches.
    pub compat: EndpointCompat,
    /// Model to request instead of the session's model, if remapped.
    pub model_override: Option<CompactString>,
}

impl fmt::Debug for ResolvedEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers: Vec<&str> = self.headers.keys().map(CompactString::as_str).collect();
        f.debug_struct("ResolvedEndpoint")
            .field("name", &self.name)
            .field("api", &self.api)
            .field("base_url", &crate::tools::redact_url(&self.base_url))
            .field("auth", &self.auth)
            .field("header_names", &headers)
            .field("compat", &self.compat)
            .field("model_override", &self.model_override)
            .finish()
    }
}

/// Removes CR/LF so a value cannot inject extra header lines.
fn header_value(value: &str) -> String {
    value.replace(['\r', '\n'], " ")
}

/// Provider id fleet registers in Codex's `model_providers` table.
pub const CODEX_PROVIDER_ID: &str = "fleet_endpoint";

/// Environment changes (`None` = remove the variable) that point Claude Code
/// at `ep`.
#[must_use]
pub fn claude_env(ep: &ResolvedEndpoint) -> Vec<(String, Option<String>)> {
    let mut env: Vec<(String, Option<String>)> = vec![
        ("ANTHROPIC_BASE_URL".into(), Some(ep.base_url.clone())),
        // Either flag sends Claude Code to a cloud provider and silently
        // ignores the base URL.
        ("CLAUDE_CODE_USE_BEDROCK".into(), None),
        ("CLAUDE_CODE_USE_VERTEX".into(), None),
        ("CLAUDE_CODE_USE_FOUNDRY".into(), None),
        // A routed session authenticates only with the chosen profile.
        ("CLAUDE_CODE_OAUTH_TOKEN".into(), None),
    ];
    match &ep.auth {
        ResolvedAuth::None => {
            env.push(("ANTHROPIC_AUTH_TOKEN".into(), None));
            env.push(("ANTHROPIC_API_KEY".into(), None));
        }
        ResolvedAuth::Bearer(secret) => {
            env.push((
                "ANTHROPIC_AUTH_TOKEN".into(),
                Some(secret.expose().to_owned()),
            ));
            // Blank so a stored key does not win over the bearer.
            env.push(("ANTHROPIC_API_KEY".into(), Some(String::new())));
        }
        ResolvedAuth::ApiKey(secret) => {
            env.push(("ANTHROPIC_API_KEY".into(), Some(secret.expose().to_owned())));
            env.push(("ANTHROPIC_AUTH_TOKEN".into(), None));
        }
    }
    if !ep.headers.is_empty() {
        // Newline-separated `Name: Value` pairs sent on every request.
        let joined = ep
            .headers
            .iter()
            .map(|(name, value)| format!("{}: {}", header_value(name), header_value(value)))
            .collect::<Vec<_>>()
            .join("\n");
        env.push(("ANTHROPIC_CUSTOM_HEADERS".into(), Some(joined)));
    }
    if ep.compat.disable_betas {
        env.push((
            "CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS".into(),
            Some("1".into()),
        ));
    }
    if ep.compat.disable_prompt_caching {
        env.push(("DISABLE_PROMPT_CACHING".into(), Some("1".into())));
    }
    if ep.compat.no_inline_tools {
        env.push(("CLAUDE_CODE_INLINE_TOOLS".into(), Some("false".into())));
    }
    env
}

/// A stable id for a session that does not reveal it: `fleet-` plus 32 hex
/// digits of the SHA-256 of the session id. Whatever sits on the other side of
/// an endpoint (a pooling proxy, a corporate gateway, a hosted API) is a third
/// party, and fleet's own ids stay with fleet (Canopy's `opaqueSessionId`).
#[must_use]
pub fn opaque_session_id(session: SessionId) -> String {
    let digest = Sha256::digest(session.to_string().as_bytes());
    let mut out = String::from("fleet-");
    for byte in &digest[..16] {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Affinity headers that keep a session (and its delegates) on one upstream
/// account when routed through a pooling proxy.
///
/// Values are always [`opaque_session_id`] hashes, **for every profile kind**:
/// a generic endpoint must not receive raw fleet session ids either.
#[must_use]
pub fn affinity_headers(
    session: SessionId,
    parent: Option<SessionId>,
) -> Vec<(&'static str, String)> {
    let mut headers = vec![("X-Session-ID", opaque_session_id(session))];
    if let Some(parent) = parent {
        headers.push(("X-Parent-Session-ID", opaque_session_id(parent)));
    }
    headers
}

/// `codex -c key=value` overrides (values are TOML literals) that register
/// `ep` as a model provider and select it. The credential, if any, is passed
/// through the environment variable named by the returned
/// [`CodexEndpoint::env`] so it never appears in argv.
#[must_use]
pub fn codex_config(ep: &ResolvedEndpoint) -> CodexEndpoint {
    let wire_api = match ep.api {
        EndpointApi::OpenAiChat => "chat",
        EndpointApi::OpenAiResponses | EndpointApi::Anthropic | EndpointApi::Gemini => "responses",
        EndpointApi::Unknown => {
            return CodexEndpoint {
                overrides: Vec::new(),
                env: Vec::new(),
            };
        }
    };
    let id = CODEX_PROVIDER_ID;
    let mut overrides = vec![
        (format!("model_providers.{id}.name"), toml_string(&ep.name)),
        (
            format!("model_providers.{id}.base_url"),
            toml_string(&ep.base_url),
        ),
        (
            format!("model_providers.{id}.wire_api"),
            toml_string(wire_api),
        ),
        (
            format!("model_providers.{id}.requires_openai_auth"),
            "false".to_owned(),
        ),
        ("model_provider".to_owned(), toml_string(id)),
    ];
    let mut env = Vec::new();
    match &ep.auth {
        ResolvedAuth::None => {}
        ResolvedAuth::Bearer(secret) | ResolvedAuth::ApiKey(secret) => {
            overrides.push((
                format!("model_providers.{id}.env_key"),
                toml_string(CODEX_KEY_ENV),
            ));
            env.push((CODEX_KEY_ENV.to_owned(), Some(secret.expose().to_owned())));
        }
    }
    for (name, value) in &ep.headers {
        overrides.push((
            format!("model_providers.{id}.http_headers.{name}"),
            toml_string(value),
        ));
    }
    if let Some(model) = &ep.model_override {
        overrides.push(("model".to_owned(), toml_string(model)));
    }
    CodexEndpoint { overrides, env }
}

/// Environment variable Codex reads the endpoint credential from.
pub const CODEX_KEY_ENV: &str = "FLEET_ENDPOINT_API_KEY";

/// Fleet-owned and process-critical names that gateway credentials and
/// account-proxy keys cannot reference via `env:`.
///
/// On Unix, matching is exact and the Codex removal policy leaves every listed
/// name alone. On Windows, matching uses ASCII case-insensitive comparison
/// across both this list and [`WINDOWS_ESSENTIAL_ENV_NAMES`]. Essential OS,
/// runtime, and Fleet-owned names stay protected from removal across every
/// driver, while rejected Codex startup profiles record every spelling of
/// `CODEX_HOME` in the Codex driver's removal set so ambient values are
/// suppressed unless set explicitly by the session.
pub const RESERVED_CODEX_ENV_NAMES: &[&str] = &[
    SESSION_HOME_ENV,
    SESSION_CREDENTIAL_ENV,
    CODEX_KEY_ENV,
    "PATH",
    "HOME",
    "CODEX_HOME",
    "USER",
    "SHELL",
    "TMPDIR",
    "LANG",
];

/// Environment variable naming Codex's home directory.
#[cfg(windows)]
pub const CODEX_HOME_ENV: &str = "CODEX_HOME";

/// Non-essential POSIX allowlist environment variable names that cannot serve
/// as gateway or account-proxy `env:` references on Windows.
///
/// Ordinary launches inherit these variables through `SAFE_ENV_ALLOWLIST`.
/// When startup rejects a stored or configured entry naming one of them, the
/// daemon records the name in the shared removal set so child processes do not
/// inherit the rejected credential value.
#[cfg(windows)]
pub const WINDOWS_RESERVED_ALLOWLIST_ENV_NAMES: &[&str] =
    &["LOGNAME", "LC_ALL", "LC_CTYPE", "TERM", "TZ"];

/// Essential OS, runtime, and Fleet-owned environment variable names that
/// Windows environment suppression never strips from any harness child.
#[cfg(windows)]
pub const WINDOWS_ESSENTIAL_ENV_NAMES: &[&str] = &[
    SESSION_HOME_ENV,
    SESSION_CREDENTIAL_ENV,
    SESSION_ID_ENV,
    CODEX_KEY_ENV,
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "TMPDIR",
    "SHELL",
    "SYSTEMROOT",
    "WINDIR",
    "SYSTEMDRIVE",
    "COMSPEC",
    "PATHEXT",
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
    "OS",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
];

/// Whether `name` matches an entry in [`WINDOWS_ESSENTIAL_ENV_NAMES`] using
/// ASCII case-insensitive comparison.
#[cfg(windows)]
#[must_use]
pub fn is_essential_windows_env_name(name: &str) -> bool {
    WINDOWS_ESSENTIAL_ENV_NAMES
        .iter()
        .any(|essential| name.eq_ignore_ascii_case(essential))
}

/// Whether `name` matches `CODEX_HOME` using ASCII case-insensitive comparison.
#[cfg(windows)]
#[must_use]
pub fn is_codex_home_env_name(name: &str) -> bool {
    name.eq_ignore_ascii_case(CODEX_HOME_ENV)
}

/// Whether `name` matches an entry in [`RESERVED_CODEX_ENV_NAMES`] (or, on
/// Windows, [`WINDOWS_ESSENTIAL_ENV_NAMES`] or
/// [`WINDOWS_RESERVED_ALLOWLIST_ENV_NAMES`]).
///
/// On Windows, names compare with ASCII case-insensitive matching consistent
/// with ordinal environment key lookup.
#[must_use]
pub fn is_reserved_codex_env_name(name: &str) -> bool {
    #[cfg(windows)]
    {
        RESERVED_CODEX_ENV_NAMES
            .iter()
            .chain(WINDOWS_RESERVED_ALLOWLIST_ENV_NAMES)
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
            || is_essential_windows_env_name(name)
    }
    #[cfg(not(windows))]
    {
        RESERVED_CODEX_ENV_NAMES.contains(&name)
    }
}

/// Codex configuration for an endpoint. `Debug` redacts env values.
#[derive(Clone, PartialEq, Eq)]
pub struct CodexEndpoint {
    /// `(dotted.key, toml_value)` pairs for `-c` or thread config.
    pub overrides: Vec<(String, String)>,
    /// Environment for the app-server process (`None` = remove).
    pub env: Vec<(String, Option<String>)>,
}

impl fmt::Debug for CodexEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let env: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("CodexEndpoint")
            .field("overrides", &self.overrides)
            .field("env_keys", &env)
            .finish()
    }
}

/// Quotes `s` as a TOML basic string.
fn toml_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04X}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ep(auth: ResolvedAuth) -> ResolvedEndpoint {
        ResolvedEndpoint {
            name: "proxy".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:8317".into(),
            auth,
            headers: BTreeMap::new(),
            compat: EndpointCompat::default(),
            model_override: None,
        }
    }

    fn get<'a>(env: &'a [(String, Option<String>)], key: &str) -> Option<&'a Option<String>> {
        env.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    #[test]
    fn claude_bearer_sets_token_blanks_key_and_clears_cloud_flags() {
        let env = claude_env(&ep(ResolvedAuth::Bearer(Secret::new("tok"))));
        assert_eq!(
            get(&env, "ANTHROPIC_BASE_URL"),
            Some(&Some("http://127.0.0.1:8317".into()))
        );
        assert_eq!(get(&env, "ANTHROPIC_AUTH_TOKEN"), Some(&Some("tok".into())));
        assert_eq!(get(&env, "ANTHROPIC_API_KEY"), Some(&Some(String::new())));
        assert_eq!(get(&env, "CLAUDE_CODE_USE_BEDROCK"), Some(&None));
        assert_eq!(get(&env, "CLAUDE_CODE_USE_VERTEX"), Some(&None));
        assert_eq!(get(&env, "CLAUDE_CODE_USE_FOUNDRY"), Some(&None));
        assert_eq!(get(&env, "CLAUDE_CODE_OAUTH_TOKEN"), Some(&None));
    }

    #[test]
    fn claude_headers_and_compat() {
        let mut e = ep(ResolvedAuth::None);
        e.headers.insert("X-A".into(), "1".into());
        e.headers.insert("X-B".into(), "2".into());
        e.compat = EndpointCompat {
            disable_betas: true,
            disable_prompt_caching: true,
            no_inline_tools: true,
        };
        let env = claude_env(&e);
        assert_eq!(
            get(&env, "ANTHROPIC_CUSTOM_HEADERS"),
            Some(&Some("X-A: 1\nX-B: 2".into()))
        );
        assert_eq!(
            get(&env, "CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS"),
            Some(&Some("1".into()))
        );
        assert_eq!(get(&env, "DISABLE_PROMPT_CACHING"), Some(&Some("1".into())));
        assert_eq!(
            get(&env, "CLAUDE_CODE_INLINE_TOOLS"),
            Some(&Some("false".into()))
        );
        assert_eq!(get(&env, "ANTHROPIC_AUTH_TOKEN"), Some(&None));
    }

    #[test]
    fn codex_registers_and_selects_provider_without_secret_in_argv() {
        let mut e = ep(ResolvedAuth::Bearer(Secret::new("sk-secret")));
        e.api = EndpointApi::OpenAiResponses;
        e.headers.insert("X-Session-ID".into(), "s1".into());
        e.model_override = Some("gpt-x".into());
        let cfg = codex_config(&e);
        let o: BTreeMap<_, _> = cfg.overrides.iter().cloned().collect();
        assert_eq!(o["model_provider"], "\"fleet_endpoint\"");
        assert_eq!(
            o["model_providers.fleet_endpoint.base_url"],
            "\"http://127.0.0.1:8317\""
        );
        assert_eq!(
            o["model_providers.fleet_endpoint.wire_api"],
            "\"responses\""
        );
        assert_eq!(
            o["model_providers.fleet_endpoint.requires_openai_auth"],
            "false"
        );
        assert_eq!(
            o["model_providers.fleet_endpoint.env_key"],
            "\"FLEET_ENDPOINT_API_KEY\""
        );
        assert_eq!(
            o["model_providers.fleet_endpoint.http_headers.X-Session-ID"],
            "\"s1\""
        );
        assert_eq!(o["model"], "\"gpt-x\"");
        assert!(cfg.overrides.iter().all(|(_, v)| !v.contains("sk-secret")));
        assert_eq!(
            cfg.env,
            vec![(CODEX_KEY_ENV.to_owned(), Some("sk-secret".to_owned()))]
        );
    }

    #[test]
    fn toml_strings_are_escaped() {
        assert_eq!(toml_string("a\"b\\c\n"), "\"a\\\"b\\\\c\\n\"");
        assert_eq!(toml_string("\u{1}"), "\"\\u0001\"");
    }

    #[test]
    fn header_values_cannot_inject_lines() {
        let mut e = ep(ResolvedAuth::None);
        e.headers.insert("X-A".into(), "1\nEvil: yes".into());
        let env = claude_env(&e);
        assert_eq!(
            get(&env, "ANTHROPIC_CUSTOM_HEADERS"),
            Some(&Some("X-A: 1 Evil: yes".into()))
        );
    }

    #[test]
    fn affinity_ids_are_hashed_for_every_profile_kind() {
        let (session, parent) = (SessionId::new(), SessionId::new());
        let headers = affinity_headers(session, Some(parent));
        let get = |name: &str| headers.iter().find(|(n, _)| *n == name).map(|(_, v)| v);
        let sid = get("X-Session-ID").unwrap();
        let pid = get("X-Parent-Session-ID").unwrap();
        assert_eq!(*sid, opaque_session_id(session));
        assert_eq!(*pid, opaque_session_id(parent));
        for (value, raw) in [(sid, session), (pid, parent)] {
            assert!(
                value.starts_with("fleet-") && value.len() == 6 + 32,
                "{value}"
            );
            assert!(!value.contains(&raw.to_string()), "{value}");
        }
        assert_ne!(sid, pid);
        assert_eq!(*sid, opaque_session_id(session), "stable per session");
        assert_eq!(affinity_headers(session, None).len(), 1);
    }

    #[test]
    fn codex_debug_redacts_env() {
        let cfg = codex_config(&ep(ResolvedAuth::Bearer(Secret::new("sk-secret"))));
        assert!(!format!("{cfg:?}").contains("sk-secret"));
    }

    #[test]
    fn secrets_are_redacted_in_debug() {
        let e = ep(ResolvedAuth::Bearer(Secret::new("tok")));
        assert!(!format!("{e:?}").contains("tok\""));
        assert!(format!("{e:?}").contains("<redacted>"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_reserved_and_essential_env_names_use_ascii_case_matching() {
        for reserved in [
            "CODEX_HOME",
            "Codex_Home",
            "codex_home",
            "path",
            "home",
            "user",
            "shell",
            "tmpdir",
            "lang",
            "systemroot",
            "WinDir",
            "ComSpec",
            "PathExt",
            "UserProfile",
            "AppData",
            "LocalAppData",
            "Temp",
            "tmp",
            "Fleet_Session_Credential",
            "Fleet_Session_Id",
        ] {
            assert!(is_reserved_codex_env_name(reserved), "{reserved}");
        }
        assert!(is_codex_home_env_name("CODEX_HOME"));
        assert!(is_codex_home_env_name("Codex_Home"));
        assert!(is_codex_home_env_name("codex_home"));
        assert!(!is_essential_windows_env_name("CODEX_HOME"));
        assert!(!is_essential_windows_env_name("codex_home"));
        for reserved_allowlist in ["LOGNAME", "logname", "LC_ALL", "lc_ctype", "TERM", "tz"] {
            assert!(
                is_reserved_codex_env_name(reserved_allowlist),
                "{reserved_allowlist}"
            );
            assert!(
                !is_essential_windows_env_name(reserved_allowlist),
                "{reserved_allowlist}"
            );
        }
        for essential in [
            "home",
            "user",
            "shell",
            "tmpdir",
            "lang",
            "path",
            "systemroot",
            "windir",
            "comspec",
            "pathext",
            "userprofile",
            "appdata",
            "localappdata",
            "temp",
            "tmp",
            "Fleet_Session_Home",
            "Fleet_Session_Credential",
            "Fleet_Session_Id",
            "Fleet_Endpoint_Api_Key",
        ] {
            assert!(is_essential_windows_env_name(essential), "{essential}");
        }
        for allowed in [
            "CUSTOM_GATEWAY_TOKEN",
            "OPENAI_API_KEY",
            "Codex_Home_Extra",
            "\u{017f}hell",
            "FLEET_SE\u{00df}ION_CREDENTIAL",
            "FLEET_ENDPOINT_API_\u{212a}EY",
            "W\u{0131}NDIR",
        ] {
            assert!(!is_reserved_codex_env_name(allowed), "{allowed}");
            assert!(!is_essential_windows_env_name(allowed), "{allowed}");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_gateway_binding_spawn_session_keeps_essential_vars() {
        use tokio::io::{AsyncBufReadExt as _, BufReader};

        const HELPER_ENV: &str = "FLEET_HARNESS_BINDING_ESSENTIAL_HELPER";
        const TEST_NAME: &str =
            "endpoint::tests::windows_gateway_binding_spawn_session_keeps_essential_vars";

        if std::env::var_os(HELPER_ENV).is_some() {
            use std::io::Write as _;
            let read = |k: &str| std::env::var(k).unwrap_or_else(|_| "<missing>".to_owned());
            let mut out = std::io::stdout();
            writeln!(out, "ENV_HOME={}", read("HOME")).unwrap();
            writeln!(out, "ENV_SYSTEMROOT={}", read("SYSTEMROOT")).unwrap();
            writeln!(out, "ENV_GATEWAY_KEY={}", read("CUSTOM_GATEWAY_TOKEN")).unwrap();
            out.flush().unwrap();
            return;
        }

        let binding = GatewayEnvBinding::default();
        let names = GatewayEnvNames::default();
        names.write().extend([
            "home".to_owned(),
            "systemroot".to_owned(),
            "CUSTOM_GATEWAY_TOKEN".to_owned(),
        ]);
        binding.bind(&names).unwrap();

        let exe = std::env::current_exe().unwrap();
        let supervisor = fleet_proc::Supervisor::new();
        let policy = fleet_proc::EnvPolicy::inherit()
            .set("HOME", r"C:\fleet\home")
            .set("CUSTOM_GATEWAY_TOKEN", "should-be-removed");
        let edits = vec![(HELPER_ENV.to_owned(), Some("1".to_owned()))];
        let spec = fleet_proc::SpawnSpec::new(&exe)
            .arg("--exact")
            .arg(TEST_NAME)
            .arg("--nocapture")
            .env(policy.set(HELPER_ENV, "1"))
            .stdin(fleet_proc::StdioMode::Null);
        let mut child = binding
            .spawn_session(&supervisor, spec, &[], &edits)
            .expect("spawn helper");
        let stdout = child.take_stdout().expect("stdout");
        let mut lines = BufReader::new(stdout).lines();
        let (mut home, mut systemroot, mut gateway_key) = (None, None, None);
        while let Some(line) = lines.next_line().await.expect("read stdout") {
            if let Some(v) = line.strip_prefix("ENV_HOME=") {
                home = Some(v.to_owned());
            } else if let Some(v) = line.strip_prefix("ENV_SYSTEMROOT=") {
                systemroot = Some(v.to_owned());
            } else if let Some(v) = line.strip_prefix("ENV_GATEWAY_KEY=") {
                gateway_key = Some(v.to_owned());
            }
        }
        let status = child.wait().await.expect("wait helper");
        assert!(status.success(), "helper failed: {status:?}");
        assert_eq!(home.as_deref(), Some(r"C:\fleet\home"));
        assert_ne!(systemroot.as_deref(), Some("<missing>"));
        assert_eq!(gateway_key.as_deref(), Some("<missing>"));
    }
}
