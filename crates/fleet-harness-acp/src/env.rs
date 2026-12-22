//! The environment an agent process inherits from the daemon.
//!
//! [`InheritedEnv::resolve`] turns a session's [`EnvInherit`] policy plus the
//! agent's declared extra names into the concrete variables copied from the
//! daemon. The result feeds both the spawn (as an `EnvPolicy::clean()` plus
//! explicit sets, so exactly what was hashed is what the child sees) and the
//! process pool key (two sessions with different effective environments never
//! share a process).

use std::ffi::{OsStr, OsString};

use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV};
use fleet_harness::EnvInherit;
use fleet_proc::{EnvPolicy, SAFE_ENV_ALLOWLIST};
#[cfg(windows)]
use fleet_proc::{WinEnvKey, windows_env_key_cmp, windows_env_key_eq, windows_env_key_fold};
use sha2::{Digest as _, Sha256};

#[cfg(windows)]
const WINDOWS_SAFE_ENV_ALLOWLIST: &[&str] = &[
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
];

fn safe_env_allowlist() -> impl Iterator<Item = &'static str> {
    #[cfg(windows)]
    {
        SAFE_ENV_ALLOWLIST
            .iter()
            .copied()
            .chain(WINDOWS_SAFE_ENV_ALLOWLIST.iter().copied())
    }
    #[cfg(not(windows))]
    {
        SAFE_ENV_ALLOWLIST.iter().copied()
    }
}

#[cfg(windows)]
type FoldedKey = WinEnvKey;
#[cfg(not(windows))]
type FoldedKey = String;

#[cfg(windows)]
fn fold_key_str(key: &str) -> FoldedKey {
    WinEnvKey::from_name(key)
}

#[cfg(not(windows))]
fn fold_key_str(key: &str) -> FoldedKey {
    key.to_owned()
}

/// Compares environment variable names using Windows ordinal case-folding on
/// Windows and exact matching on Unix.
pub(crate) fn env_key_eq(a: &str, b: &str) -> bool {
    #[cfg(windows)]
    {
        windows_env_key_eq(OsStr::new(a), OsStr::new(b))
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

/// Checks whether `name` starts with `prefix` using Windows ordinal
/// case-folding on Windows and exact byte matching on Unix.
pub(crate) fn env_key_starts_with(name: &OsStr, prefix: &str) -> bool {
    #[cfg(windows)]
    {
        WinEnvKey::from_os(name).starts_with(&WinEnvKey::from_name(prefix))
    }
    #[cfg(not(windows))]
    {
        name.as_encoded_bytes().starts_with(prefix.as_bytes())
    }
}

#[cfg(windows)]
fn hash_env_key(hasher: &mut Sha256, key: &OsStr) {
    let folded = windows_env_key_fold(key);
    hasher.update((folded.len() as u64).to_le_bytes());
    for unit in folded {
        hasher.update(unit.to_le_bytes());
    }
}

#[cfg(not(windows))]
fn hash_env_key(hasher: &mut Sha256, key: &OsStr) {
    hasher.update(key.as_encoded_bytes());
}

/// Canonicalized environment edits produced by applying agent defaults and
/// session edits in order with last-edit-wins semantics under the process
/// launcher's case-equivalence rule (Windows ordinal case-folding on Windows,
/// exact on Unix).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CanonicalEnvEdits {
    entries: Vec<(FoldedKey, String, Option<String>)>,
}

impl CanonicalEnvEdits {
    /// Canonicalizes `agent_env` followed by `edits` using the active platform
    /// launcher's case-equivalence rule.
    pub(crate) fn from_edits(
        agent_env: &[(String, String)],
        edits: &[(String, Option<String>)],
    ) -> Self {
        let mut out = Self {
            entries: Vec::with_capacity(agent_env.len() + edits.len()),
        };
        for (key, value) in agent_env {
            out.set(key.clone(), value.clone());
        }
        for (key, value) in edits {
            match value {
                Some(value) => out.set(key.clone(), value.clone()),
                None => out.remove(key.clone()),
            }
        }
        out
    }

    pub(crate) fn set(&mut self, key: String, value: String) {
        self.apply_edit(key, Some(value));
    }

    pub(crate) fn remove(&mut self, key: String) {
        self.apply_edit(key, None);
    }

    fn apply_edit(&mut self, key: String, value: Option<String>) {
        let folded = fold_key_str(&key);
        if let Some(pos) = self.entries.iter().position(|(k, _, _)| k == &folded) {
            self.entries.remove(pos);
        }
        self.entries.push((folded, key, value));
    }

    /// Feeds the canonical effective edits into `hasher` in sorted folded-key
    /// order so independent variables do not depend on input order.
    pub(crate) fn hash_into(&self, hasher: &mut Sha256) {
        let mut sorted: Vec<(&str, Option<&str>)> = self
            .entries
            .iter()
            .filter(|(_, key, _)| !session_identity(OsStr::new(key)))
            .map(|(_, key, value)| (key.as_str(), value.as_deref()))
            .collect();
        #[cfg(windows)]
        sorted.sort_unstable_by(|a, b| windows_env_key_cmp(OsStr::new(a.0), OsStr::new(b.0)));
        #[cfg(not(windows))]
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (key, value) in sorted {
            hash_env_key(hasher, OsStr::new(key));
            hasher.update([0]);
            match value {
                Some(v) => {
                    hasher.update([1]);
                    hasher.update(v.as_bytes());
                }
                None => hasher.update([2]),
            }
            hasher.update([0]);
        }
    }

    /// Applies each canonical final edit to `policy`.
    pub(crate) fn apply_to(&self, mut policy: EnvPolicy) -> EnvPolicy {
        for (_, key, value) in &self.entries {
            policy = match value {
                Some(value) => policy.set(key, value),
                None => policy.remove(key),
            };
        }
        policy
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(_, key, _)| key.as_str())
    }

    pub(crate) fn is_removed_os(&self, name: &OsStr) -> bool {
        #[cfg(windows)]
        {
            let folded = WinEnvKey::from_os(name);
            self.entries
                .iter()
                .find(|(k, _, _)| k == &folded)
                .is_some_and(|(_, _, value)| value.is_none())
        }
        #[cfg(not(windows))]
        {
            self.entries
                .iter()
                .find(|(k, _, _)| k.as_bytes() == name.as_encoded_bytes())
                .is_some_and(|(_, _, value)| value.is_none())
        }
    }

    pub(crate) fn to_edits(&self) -> Vec<(String, Option<String>)> {
        self.entries
            .iter()
            .map(|(_, key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

/// Whether `name` is selected by `pattern`: an exact name, or a prefix when
/// the pattern ends in `*` (`ANTHROPIC_*`).
fn selects(pattern: &str, name: &OsStr) -> bool {
    #[cfg(windows)]
    {
        match pattern.strip_suffix('*') {
            Some(prefix) => env_key_starts_with(name, prefix),
            None => windows_env_key_eq(name, OsStr::new(pattern)),
        }
    }
    #[cfg(not(windows))]
    {
        let Some(name) = name.to_str() else {
            return false;
        };
        match pattern.strip_suffix('*') {
            Some(prefix) => name.starts_with(prefix),
            None => name == pattern,
        }
    }
}

/// The variables a harness process inherits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InheritedEnv {
    /// Everything (`EnvInherit::All`); `digest` stands for the whole set in
    /// the pool key.
    All { digest: [u8; 32] },
    /// Exactly these variables, sorted by name.
    Vars(Vec<(OsString, OsString)>),
}

impl InheritedEnv {
    /// Resolves `policy` against the daemon's current environment.
    /// `agent_extra` are the agent's own names/prefixes.
    pub(crate) fn resolve(policy: &EnvInherit, agent_extra: &[String]) -> Self {
        Self::resolve_from(policy, agent_extra, std::env::vars_os())
    }

    fn resolve_from(
        policy: &EnvInherit,
        agent_extra: &[String],
        vars: impl Iterator<Item = (OsString, OsString)>,
    ) -> Self {
        let user_extra: &[String] = match policy {
            EnvInherit::MinimalPlus(names) => names,
            _ => &[],
        };
        let mut picked: Vec<(OsString, OsString)> = match policy {
            EnvInherit::All => vars.collect(),
            EnvInherit::Minimal | EnvInherit::MinimalPlus(_) => vars
                .filter(|(name, _)| {
                    safe_env_allowlist().any(|safe| selects(safe, name))
                        || agent_extra
                            .iter()
                            .chain(user_extra)
                            .any(|pattern| selects(pattern, name))
                })
                .collect(),
        };
        #[cfg(windows)]
        picked.sort_unstable_by(|a, b| windows_env_key_cmp(&a.0, &b.0).then_with(|| a.0.cmp(&b.0)));
        #[cfg(not(windows))]
        picked.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if matches!(policy, EnvInherit::All) {
            let mut hasher = Sha256::new();
            update(&mut hasher, &picked);
            return Self::All {
                digest: hasher.finalize().into(),
            };
        }
        Self::Vars(picked)
    }

    /// The spawn policy that realizes this set.
    pub(crate) fn policy(&self) -> EnvPolicy {
        match self {
            Self::All { .. } => EnvPolicy::inherit(),
            Self::Vars(vars) => vars
                .iter()
                .fold(EnvPolicy::clean(), |policy, (k, v)| policy.set(k, v)),
        }
    }

    /// Feeds this set into a pool-key hash.
    pub(crate) fn hash_into(&self, hasher: &mut Sha256) {
        match self {
            Self::All { digest } => {
                hasher.update([0]);
                hasher.update(digest);
            }
            Self::Vars(vars) => {
                hasher.update([1]);
                update(hasher, vars);
            }
        }
    }

    /// Names of the inherited variables (never values).
    #[cfg(test)]
    pub(crate) fn names(&self) -> Vec<String> {
        match self {
            Self::All { .. } => vec!["*".to_owned()],
            Self::Vars(vars) => vars
                .iter()
                .map(|(k, _)| k.to_string_lossy().into_owned())
                .collect(),
        }
    }
}

pub(crate) fn session_identity(name: &OsStr) -> bool {
    #[cfg(windows)]
    {
        [SESSION_ID_ENV, SESSION_CREDENTIAL_ENV]
            .into_iter()
            .any(|key| windows_env_key_eq(name, OsStr::new(key)))
    }
    #[cfg(not(windows))]
    {
        let bytes = name.as_encoded_bytes();
        [SESSION_ID_ENV, SESSION_CREDENTIAL_ENV]
            .into_iter()
            .any(|key| bytes == key.as_bytes())
    }
}

fn update(hasher: &mut Sha256, vars: &[(OsString, OsString)]) {
    for (k, v) in vars {
        if session_identity(k) {
            continue;
        }
        hash_env_key(hasher, k);
        hasher.update([0]);
        hasher.update(v.as_encoded_bytes());
        hasher.update([0]);
    }
}

#[cfg(feature = "test-support")]
/// Assembles the process policy for daemon launch tests without reading the parent environment.
pub fn spawn_env_for_test(
    agent: &crate::AcpAgentConfig,
    session: &fleet_harness::SessionSpec,
) -> Result<EnvPolicy, fleet_harness::HarnessError> {
    let inherited =
        InheritedEnv::resolve_from(&session.env_inherit, &agent.env_inherit, std::iter::empty());
    let required = agent.required_account_proxy.is_some();
    let edits =
        crate::driver::launch_env(agent, session.endpoint.as_ref(), &session.env, required)?;
    Ok(
        crate::connection::spawn_spec(agent, &agent.command, &inherited, &edits)
            .env_policy()
            .clone(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_identity_matches_platform_case_rules() {
        for key in ["Fleet_Session_Id", "fleet_session_credential"] {
            let name = OsStr::new(key);
            assert_eq!(session_identity(name), cfg!(windows));
        }
        assert!(session_identity(OsStr::new(SESSION_ID_ENV)));
        assert!(session_identity(OsStr::new(SESSION_CREDENTIAL_ENV)));
        assert!(!session_identity(OsStr::new("FLEET_SESSION_HOME")));
    }

    fn env() -> Vec<(OsString, OsString)> {
        [
            ("PATH", "/bin"),
            ("HOME", "/h"),
            ("ANTHROPIC_API_KEY", "a"),
            ("CLAUDE_CONFIG_DIR", "/c"),
            ("OPENAI_API_KEY", "o"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
            ("FLEET_HOME", "/f"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
    }

    fn names(policy: &EnvInherit, extra: &[&str]) -> Vec<String> {
        let extra: Vec<String> = extra.iter().map(|s| (*s).to_owned()).collect();
        InheritedEnv::resolve_from(policy, &extra, env().into_iter()).names()
    }

    #[test]
    fn minimal_is_the_safe_set_plus_the_agents_declared_names() {
        assert_eq!(names(&EnvInherit::Minimal, &[]), ["HOME", "PATH"]);
        assert_eq!(
            names(&EnvInherit::Minimal, &["ANTHROPIC_*", "CLAUDE_*"]),
            ["ANTHROPIC_API_KEY", "CLAUDE_CONFIG_DIR", "HOME", "PATH"]
        );
    }

    #[tokio::test]
    async fn antigravity_spawn_uses_a_clean_environment_by_default() {
        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        use fleet_harness::SessionSpec;

        const FIXTURE: &str = "FLEET_ACP_CLEAN_ENV_FIXTURE";
        const PATH: &str = "/session/bin:/usr/local/bin";
        const FORBIDDEN: &[&str] = &[
            "SSH_AUTH_SOCK",
            "SSH_CONNECTION",
            "SSH_TTY",
            "AGY_CONFIG_DIR",
            "AGY_DEBUG",
            "GEMINI_HOME",
            "BROWSER",
            "GOOGLE_API_KEY",
            "GOOGLE_CLOUD_PROJECT",
            "GEMINI_API_KEY",
            "GEMINI_MODEL",
        ];
        if std::env::var_os(FIXTURE).is_some() {
            let expected = if cfg!(unix) {
                "/session/bin:/usr/local/bin:/opt/homebrew/bin"
            } else {
                PATH
            };
            assert!(
                std::env::var_os("PATH").is_some_and(|path| path == expected),
                "ACP session PATH must keep its prefix and append missing fallbacks"
            );
            for name in FORBIDDEN {
                assert!(std::env::var_os(name).is_none(), "unexpected {name}");
            }
            return;
        }
        let agent = crate::agents::AcpAgentConfig::antigravity(
            "agy",
            std::path::Path::new("fleet-home"),
            "fleet-home/acp/antigravity",
            Some("fleet-home/acp/antigravity-routed"),
            false,
        );
        let mut session = SessionSpec::new(SessionId::new(), HarnessKind::Acp, ".".into());
        session.env.push(("PATH".into(), Some(PATH.into())));
        let session_patterns = match &session.env_inherit {
            EnvInherit::Minimal => &[][..],
            EnvInherit::MinimalPlus(patterns) => patterns.as_slice(),
            EnvInherit::All => panic!("the default session inherits the full environment"),
        };
        for pattern in safe_env_allowlist()
            .map(|pattern| -> &str { pattern })
            .chain(agent.env_inherit.iter().map(String::as_str))
            .chain(session_patterns.iter().map(String::as_str))
        {
            let stem = pattern.strip_suffix('*');
            let name = stem.unwrap_or(pattern);
            assert!(
                !selects(pattern, OsStr::new("BROWSER"))
                    && ["SSH_", "AGY_", "GOOGLE_", "GEMINI_"].iter().all(|prefix| {
                        !name.starts_with(prefix)
                            && !stem.is_some_and(|stem| prefix.starts_with(stem))
                    }),
                "allowlist pattern {pattern} admits a forbidden variable"
            );
        }
        let ambient = std::iter::once("PATH")
            .chain(FORBIDDEN.iter().copied())
            .map(|name| (name.into(), "synthetic".into()));
        let inherited =
            InheritedEnv::resolve_from(&session.env_inherit, &agent.env_inherit, ambient);
        let required = agent.required_account_proxy.is_some();
        let edits =
            crate::driver::launch_env(&agent, session.endpoint.as_ref(), &session.env, required)
                .unwrap();
        let spawn = crate::connection::spawn_spec(&agent, &agent.command, &inherited, &edits);
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        for name in FORBIDDEN {
            child.env(name, "synthetic");
        }
        spawn.env_policy().apply(&mut child);
        let output = child
            .args([
                "--exact",
                "env::tests::antigravity_spawn_uses_a_clean_environment_by_default",
            ])
            .env(FIXTURE, "1")
            .output()
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
    }

    #[test]
    fn minimal_plus_adds_exact_names_and_prefixes_without_widening_the_rest() {
        let policy = EnvInherit::MinimalPlus(vec!["OPENAI_API_KEY".into()]);
        assert_eq!(
            names(&policy, &["CLAUDE_*"]),
            ["CLAUDE_CONFIG_DIR", "HOME", "OPENAI_API_KEY", "PATH"]
        );
    }

    #[test]
    fn all_inherits_everything_and_hashes_the_whole_environment() {
        let a = InheritedEnv::resolve_from(&EnvInherit::All, &[], env().into_iter());
        let mut changed = env();
        changed[0].1 = "/other".into();
        let b = InheritedEnv::resolve_from(&EnvInherit::All, &[], changed.into_iter());
        assert!(matches!(a, InheritedEnv::All { .. }));
        assert_ne!(a, b);
    }

    #[cfg(windows)]
    #[test]
    fn windows_env_key_folding_uses_ordinal_case_rules() {
        assert!(selects("PATH", OsStr::new("Path")));
        assert!(selects("SYSTEMROOT", OsStr::new("SystemRoot")));
        assert!(selects("ANTHROPIC_*", OsStr::new("anthropic_api_key")));
        assert!(selects("APP_\u{1f80}*", OsStr::new("APP_\u{1f88}_VAL")));
        assert!(env_key_eq("APP_\u{1f80}", "APP_\u{1f88}"));
        assert!(env_key_eq("\u{00e4}", "\u{00c4}"));
        assert!(!selects("STRA\u{00df}E", OsStr::new("STRASSE")));
        assert!(!env_key_eq("STRA\u{00df}E", "STRASSE"));
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_env_key_matching_is_case_sensitive() {
        assert!(!selects("PATH", OsStr::new("Path")));
        assert!(!selects("ANTHROPIC_*", OsStr::new("anthropic_api_key")));
        assert!(!env_key_eq("\u{00e4}", "\u{00c4}"));
        assert!(!env_key_eq("APP_\u{1f80}", "APP_\u{1f88}"));
        assert!(!env_key_eq("STRA\u{00df}E", "STRASSE"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_minimal_inherits_essential_mixed_case_vars_and_hashes_equally() {
        let mixed = [
            ("Path", r"C:\Windows\System32"),
            ("SystemRoot", r"C:\Windows"),
            ("WinDir", r"C:\Windows"),
            ("ComSpec", r"C:\Windows\System32\cmd.exe"),
            ("PathExt", ".COM;.EXE"),
            ("UserProfile", r"C:\Users\u"),
            ("AppData", r"C:\Users\u\AppData\Roaming"),
            ("LocalAppData", r"C:\Users\u\AppData\Local"),
            ("Temp", r"C:\Temp"),
            ("Tmp", r"C:\Temp"),
            ("UNLISTED_TOKEN", "hidden"),
        ]
        .into_iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)));
        let resolved = InheritedEnv::resolve_from(&EnvInherit::Minimal, &[], mixed);
        let kept = resolved.names();
        assert_eq!(kept.len(), 10, "{kept:?}");
        assert!(!kept.iter().any(|k| k == "UNLISTED_TOKEN"));

        let hash_of = |key: &str| {
            let env = InheritedEnv::resolve_from(
                &EnvInherit::Minimal,
                &[],
                std::iter::once((OsString::from(key), OsString::from(r"C:\bin"))),
            );
            let mut hasher = Sha256::new();
            env.hash_into(&mut hasher);
            hasher.finalize()
        };
        assert_eq!(hash_of("Path"), hash_of("PATH"));
    }
}
