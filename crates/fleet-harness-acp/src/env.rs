//! The environment an agent process inherits from the daemon.
//!
//! [`InheritedEnv::resolve`] turns a session's [`EnvInherit`] policy plus the
//! agent's declared extra names into the concrete variables copied from the
//! daemon. The result feeds both the spawn (as an `EnvPolicy::clean()` plus
//! explicit sets, so exactly what was hashed is what the child sees) and the
//! process pool key (two sessions with different effective environments never
//! share a process).

use std::collections::HashMap;
#[cfg(windows)]
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fmt;
#[cfg(windows)]
use std::sync::OnceLock;

use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV};
use fleet_harness::EnvInherit;
use fleet_proc::{EnvPolicy, SAFE_ENV_ALLOWLIST};
#[cfg(windows)]
use fleet_proc::{WinEnvKey, windows_env_key_eq, windows_env_key_fold};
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
    "SYSTEMDRIVE",
    "HOMEDRIVE",
    "HOMEPATH",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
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
#[derive(Clone)]
pub(crate) struct CanonicalEnvEdits {
    slots: Vec<Option<(FoldedKey, String, Option<String>)>>,
    index: HashMap<FoldedKey, usize>,
}

impl fmt::Debug for CanonicalEnvEdits {
    /// Shows variable *names* only: values may be secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let set: Vec<&str> = self
            .active_entries()
            .filter_map(|(_, key, val)| val.is_some().then_some(key.as_str()))
            .collect();
        let removed: Vec<&str> = self
            .active_entries()
            .filter_map(|(_, key, val)| val.is_none().then_some(key.as_str()))
            .collect();
        f.debug_struct("CanonicalEnvEdits")
            .field("set", &set)
            .field("removed", &removed)
            .finish()
    }
}

impl PartialEq for CanonicalEnvEdits {
    fn eq(&self, other: &Self) -> bool {
        self.active_entries().eq(other.active_entries())
    }
}

impl Eq for CanonicalEnvEdits {}

impl CanonicalEnvEdits {
    /// Canonicalizes `agent_env` followed by `edits` using the active platform
    /// launcher's case-equivalence rule.
    pub(crate) fn from_edits(
        agent_env: &[(String, String)],
        edits: &[(String, Option<String>)],
    ) -> Self {
        let cap = agent_env.len() + edits.len();
        let mut out = Self {
            slots: Vec::with_capacity(cap),
            index: HashMap::with_capacity(cap),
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
        let pos = self.slots.len();
        if let Some(prev) = self.index.insert(folded.clone(), pos) {
            self.slots[prev] = None;
        }
        self.slots.push(Some((folded, key, value)));
    }

    fn active_entries(&self) -> impl Iterator<Item = &(FoldedKey, String, Option<String>)> {
        self.slots.iter().flatten()
    }

    /// Feeds the canonical effective edits into `hasher` in sorted folded-key
    /// order so independent variables do not depend on input order.
    pub(crate) fn hash_into(&self, hasher: &mut Sha256) {
        let mut sorted: Vec<(&FoldedKey, &str, Option<&str>)> = self
            .active_entries()
            .filter(|(_, key, _)| !session_identity(OsStr::new(key)))
            .map(|(folded, key, value)| (folded, key.as_str(), value.as_deref()))
            .collect();
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (_, key, value) in sorted {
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
        for (_, key, value) in self.active_entries() {
            policy = match value {
                Some(value) => policy.set(key, value),
                None => policy.remove(key),
            };
        }
        policy
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.active_entries().map(|(_, key, _)| key.as_str())
    }

    pub(crate) fn is_removed_os(&self, name: &OsStr) -> bool {
        #[cfg(windows)]
        {
            let folded = WinEnvKey::from_os(name);
            self.index
                .get(&folded)
                .and_then(|&idx| self.slots[idx].as_ref())
                .is_some_and(|(_, _, value)| value.is_none())
        }
        #[cfg(not(windows))]
        {
            name.to_str()
                .and_then(|key| self.index.get(key))
                .and_then(|&idx| self.slots[idx].as_ref())
                .is_some_and(|(_, _, value)| value.is_none())
        }
    }

    pub(crate) fn to_edits(&self) -> Vec<(String, Option<String>)> {
        self.active_entries()
            .map(|(_, key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

#[cfg(windows)]
struct WindowsPatternSet {
    exact: HashSet<WinEnvKey>,
    prefixes: Vec<WinEnvKey>,
}

#[cfg(windows)]
impl WindowsPatternSet {
    fn from_patterns<'a>(patterns: impl IntoIterator<Item = &'a str>) -> Self {
        let mut exact = HashSet::new();
        let mut prefixes = Vec::new();
        for pattern in patterns {
            if let Some(prefix) = pattern.strip_suffix('*') {
                prefixes.push(WinEnvKey::from_name(prefix));
            } else {
                exact.insert(WinEnvKey::from_name(pattern));
            }
        }
        Self { exact, prefixes }
    }

    fn matches(&self, folded: &WinEnvKey) -> bool {
        self.exact.contains(folded)
            || self
                .prefixes
                .iter()
                .any(|prefix| folded.starts_with(prefix))
    }
}

#[cfg(windows)]
fn windows_safe_env_patterns() -> &'static WindowsPatternSet {
    static SAFE: OnceLock<WindowsPatternSet> = OnceLock::new();
    SAFE.get_or_init(|| WindowsPatternSet::from_patterns(safe_env_allowlist()))
}

/// Whether `name` is selected by `pattern`: an exact name, or a prefix when
/// the pattern ends in `*` (`ANTHROPIC_*`).
#[cfg(any(not(windows), test))]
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
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum InheritedEnv {
    /// Everything (`EnvInherit::All`); `digest` stands for the whole set in
    /// the pool key.
    All { digest: [u8; 32] },
    /// Exactly these variables, sorted by name.
    Vars(Vec<(OsString, OsString)>),
}

impl fmt::Debug for InheritedEnv {
    /// Shows variable *names* only: values may be secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All { digest } => f
                .debug_struct("InheritedEnv::All")
                .field(
                    "digest",
                    &format_args!("{:02x}{:02x}..", digest[0], digest[1]),
                )
                .finish_non_exhaustive(),
            Self::Vars(vars) => {
                let names: Vec<&OsStr> = vars.iter().map(|(k, _)| k.as_os_str()).collect();
                f.debug_tuple("InheritedEnv::Vars").field(&names).finish()
            }
        }
    }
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
        #[cfg(windows)]
        let picked: Vec<(OsString, OsString)> = {
            let mut keyed: Vec<(WinEnvKey, OsString, OsString)> = match policy {
                EnvInherit::All => vars
                    .map(|(name, value)| (WinEnvKey::from_os(&name), name, value))
                    .collect(),
                EnvInherit::Minimal | EnvInherit::MinimalPlus(_) => {
                    let safe = windows_safe_env_patterns();
                    let extra = WindowsPatternSet::from_patterns(
                        agent_extra.iter().chain(user_extra).map(String::as_str),
                    );
                    vars.filter_map(|(name, value)| {
                        let folded = WinEnvKey::from_os(&name);
                        (safe.matches(&folded) || extra.matches(&folded))
                            .then_some((folded, name, value))
                    })
                    .collect()
                }
            };
            keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            keyed
                .into_iter()
                .map(|(_, name, value)| (name, value))
                .collect()
        };
        #[cfg(not(windows))]
        let picked: Vec<(OsString, OsString)> = {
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
            picked.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            picked
        };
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
            Self::Vars(vars) => EnvPolicy::snapshot(vars),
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

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_acp_process_gets_the_preset_value_before_an_inherited_one() {
        let agent = crate::AcpAgentConfig::claude_acp("/usr/bin/printenv", ".".as_ref());
        let ambient = std::iter::once(("CLAUDE_CODE_DISABLE_FILE_MENTIONS".into(), "0".into()));
        let vars = InheritedEnv::resolve_from(&EnvInherit::Minimal, &agent.env_inherit, ambient);
        let spawn = crate::connection::spawn_spec(&agent, &agent.command, &vars, &[]);
        let mut child = tokio::process::Command::new(&agent.command);
        spawn.env_policy().apply(&mut child);
        child.arg("CLAUDE_CODE_DISABLE_FILE_MENTIONS");
        let output = child.output().await.unwrap();
        assert_eq!(output.stdout, b"1\n");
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

    #[test]
    fn canonical_env_edits_indexed_last_edit_wins_matches_linear_reference() {
        let agent_env: Vec<(String, String)> = vec![
            ("FOO".into(), "1".into()),
            ("KEEP".into(), "0".into()),
            ("STRA\u{00df}E".into(), "sharp".into()),
            ("STRASSE".into(), "double".into()),
            ("APP_\u{1f80}".into(), "first".into()),
        ];
        let mut edits: Vec<(String, Option<String>)> = vec![
            ("foo".into(), Some("2".into())),
            ("STRASSE".into(), None),
            ("APP_\u{1f88}".into(), Some("second".into())),
            ("Foo".into(), None),
            ("FOO".into(), Some("3".into())),
            ("APP_\u{1f80}".into(), None),
            ("STRA\u{00df}E".into(), Some("sharp-final".into())),
        ];
        for i in 0..128 {
            edits.push((format!("BATCH_{i}"), Some(format!("v{i}"))));
        }
        for i in (0..128).step_by(2) {
            edits.push((format!("batch_{i}"), Some(format!("override-{i}"))));
        }

        let canonical = CanonicalEnvEdits::from_edits(&agent_env, &edits);

        // Linear reference using `env_key_eq` with remove-then-push order.
        let mut expected: Vec<(String, Option<String>)> = Vec::new();
        for (key, value) in &agent_env {
            if let Some(pos) = expected.iter().position(|(k, _)| env_key_eq(k, key)) {
                expected.remove(pos);
            }
            expected.push((key.clone(), Some(value.clone())));
        }
        for (key, value) in &edits {
            if let Some(pos) = expected.iter().position(|(k, _)| env_key_eq(k, key)) {
                expected.remove(pos);
            }
            expected.push((key.clone(), value.clone()));
        }

        assert_eq!(canonical.to_edits(), expected);
        assert_eq!(
            canonical,
            CanonicalEnvEdits::from_edits(&[], &expected),
            "compacted edits must equal indexed edits with tombstones"
        );
        assert!(!canonical.is_removed_os(OsStr::new("FOO")));
        assert!(!canonical.is_removed_os(OsStr::new("STRA\u{00df}E")));
        assert!(canonical.is_removed_os(OsStr::new("STRASSE")));
        assert!(canonical.is_removed_os(OsStr::new("APP_\u{1f80}")));
        #[cfg(windows)]
        {
            assert!(!canonical.is_removed_os(OsStr::new("foo")));
            assert!(canonical.is_removed_os(OsStr::new("APP_\u{1f88}")));
            assert!(
                canonical
                    .to_edits()
                    .iter()
                    .any(|(k, v)| k == "STRA\u{00df}E" && v.as_deref() == Some("sharp-final"))
            );
            assert!(
                canonical
                    .to_edits()
                    .iter()
                    .any(|(k, v)| k == "STRASSE" && v.is_none())
            );
        }
        #[cfg(not(windows))]
        {
            assert!(!canonical.is_removed_os(OsStr::new("APP_\u{1f88}")));
            assert!(
                canonical
                    .to_edits()
                    .iter()
                    .any(|(k, v)| k == "APP_\u{1f88}" && v.as_deref() == Some("second"))
            );
        }

        let mut h1 = Sha256::new();
        canonical.hash_into(&mut h1);
        let mut h2 = Sha256::new();
        CanonicalEnvEdits::from_edits(&[], &expected).hash_into(&mut h2);
        assert_eq!(h1.finalize(), h2.finalize());
    }

    #[cfg(windows)]
    #[test]
    fn windows_pre_folded_allowlist_and_patterns_match_selects() {
        let agent_extra = vec![
            "ANTHROPIC_*".to_owned(),
            "APP_\u{1f80}*".to_owned(),
            "STRA\u{00df}E".to_owned(),
        ];
        let user_extra = vec![
            "APP_\u{1f80}_EXACT".to_owned(),
            "STRA\u{00df}E_*".to_owned(),
        ];
        let policy = EnvInherit::MinimalPlus(user_extra.clone());
        let candidates = [
            ("Path", r"C:\Windows\System32"),
            ("SystemRoot", r"C:\Windows"),
            ("ComSpec", r"C:\Windows\System32\cmd.exe"),
            ("UserProfile", r"C:\Users\u"),
            ("Home", r"C:\Users\u"),
            ("anthropic_api_key", "a"),
            ("APP_\u{1f88}_TOKEN", "g1"),
            ("APP_\u{1f88}_EXACT", "g2"),
            ("STRA\u{00df}E", "sharp"),
            ("STRA\u{00df}E_SUB", "sharp-sub"),
            ("STRASSE", "double-unmatched"),
            ("STRASSE_SUB", "double-sub-unmatched"),
            ("UNLISTED_SECRET", "no"),
        ];

        let resolved = InheritedEnv::resolve_from(
            &policy,
            &agent_extra,
            candidates
                .iter()
                .map(|(k, v)| (OsString::from(k), OsString::from(v))),
        );
        let kept = resolved.names();

        let expected: Vec<String> = candidates
            .iter()
            .filter(|(name, _)| {
                let os = OsStr::new(name);
                safe_env_allowlist().any(|safe| selects(safe, os))
                    || agent_extra
                        .iter()
                        .chain(user_extra.iter())
                        .any(|pattern| selects(pattern, os))
            })
            .map(|(name, _)| (*name).to_owned())
            .collect();

        let mut kept_sorted = kept.clone();
        let mut expected_sorted = expected;
        kept_sorted.sort();
        expected_sorted.sort();
        assert_eq!(kept_sorted, expected_sorted);

        assert!(kept.iter().any(|k| k == "APP_\u{1f88}_TOKEN"));
        assert!(kept.iter().any(|k| k == "APP_\u{1f88}_EXACT"));
        assert!(kept.iter().any(|k| k == "STRA\u{00df}E"));
        assert!(kept.iter().any(|k| k == "STRA\u{00df}E_SUB"));
        assert!(!kept.iter().any(|k| k == "STRASSE"));
        assert!(!kept.iter().any(|k| k == "STRASSE_SUB"));
        assert!(!kept.iter().any(|k| k == "UNLISTED_SECRET"));
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_allowlist_and_patterns_match_exact_case() {
        let agent_extra = vec!["APP_\u{1f80}*".to_owned(), "STRA\u{00df}E".to_owned()];
        let policy = EnvInherit::MinimalPlus(vec!["APP_\u{1f80}_EXACT".to_owned()]);
        let candidates = [
            ("PATH", "/bin"),
            ("Path", "/wrong"),
            ("APP_\u{1f80}_TOKEN", "ok"),
            ("APP_\u{1f88}_TOKEN", "no"),
            ("APP_\u{1f80}_EXACT", "ok"),
            ("APP_\u{1f88}_EXACT", "no"),
            ("STRA\u{00df}E", "ok"),
            ("STRASSE", "no"),
        ];
        let kept = InheritedEnv::resolve_from(
            &policy,
            &agent_extra,
            candidates
                .iter()
                .map(|(k, v)| (OsString::from(k), OsString::from(v))),
        )
        .names();
        assert_eq!(
            kept,
            [
                "APP_\u{1f80}_EXACT",
                "APP_\u{1f80}_TOKEN",
                "PATH",
                "STRA\u{00df}E"
            ]
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_minimal_inherits_all_baseline_vars_and_excludes_unlisted() {
        let baseline = [
            ("SystemRoot", r"C:\Windows"),
            ("WinDir", r"C:\Windows"),
            ("ComSpec", r"C:\Windows\System32\cmd.exe"),
            ("PathExt", ".COM;.EXE"),
            ("UserProfile", r"C:\Users\u"),
            ("AppData", r"C:\Users\u\AppData\Roaming"),
            ("LocalAppData", r"C:\Users\u\AppData\Local"),
            ("Temp", r"C:\Temp"),
            ("Tmp", r"C:\Temp"),
            ("SystemDrive", "C:"),
            ("HomeDrive", "C:"),
            ("HomePath", r"\Users\u"),
            ("ProgramFiles", r"C:\Program Files"),
            ("ProgramFiles(x86)", r"C:\Program Files (x86)"),
            ("CommonProgramFiles", r"C:\Program Files\Common Files"),
            ("Number_Of_Processors", "8"),
            ("Processor_Architecture", "ARM64"),
            ("UNLISTED_SECRET_VAR", "never-inherit"),
        ];
        let kept = InheritedEnv::resolve_from(
            &EnvInherit::Minimal,
            &[],
            baseline
                .iter()
                .map(|(k, v)| (OsString::from(k), OsString::from(v))),
        )
        .names();
        for (name, _) in &baseline[..17] {
            assert!(
                kept.iter().any(|k| k == name),
                "missing baseline var {name}: {kept:?}"
            );
        }
        assert_eq!(kept.len(), 17, "{kept:?}");
        assert!(!kept.iter().any(|k| k == "UNLISTED_SECRET_VAR"));
    }

    #[test]
    fn env_types_debug_redacts_values_and_lists_names() {
        let secret_a = "sk-redacted-canonical-secret";
        let secret_b = "sk-redacted-inherited-secret";
        let edits = CanonicalEnvEdits::from_edits(
            &[("OPENAI_API_KEY".into(), secret_a.into())],
            &[("DROPPED_TOKEN".into(), None)],
        );
        let edits_dbg = format!("{edits:?}");
        assert!(edits_dbg.contains("OPENAI_API_KEY"), "{edits_dbg}");
        assert!(edits_dbg.contains("DROPPED_TOKEN"), "{edits_dbg}");
        assert!(!edits_dbg.contains(secret_a), "{edits_dbg}");

        let inherited_vars = InheritedEnv::Vars(vec![
            (
                OsString::from("ANTHROPIC_API_KEY"),
                OsString::from(secret_b),
            ),
            (OsString::from("PATH"), OsString::from("/usr/bin")),
        ]);
        let vars_dbg = format!("{inherited_vars:?}");
        assert!(vars_dbg.contains("ANTHROPIC_API_KEY"), "{vars_dbg}");
        assert!(vars_dbg.contains("PATH"), "{vars_dbg}");
        assert!(!vars_dbg.contains(secret_b), "{vars_dbg}");
        assert!(!vars_dbg.contains("/usr/bin"), "{vars_dbg}");

        let inherited_all = InheritedEnv::resolve_from(
            &EnvInherit::All,
            &[],
            std::iter::once((OsString::from("ALL_SECRET_KEY"), OsString::from(secret_b))),
        );
        let all_dbg = format!("{inherited_all:?}");
        assert!(!all_dbg.contains(secret_b), "{all_dbg}");
    }
}
