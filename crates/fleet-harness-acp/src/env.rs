//! The environment an agent process inherits from the daemon.
//!
//! [`InheritedEnv::resolve`] turns a session's [`EnvInherit`] policy plus the
//! agent's declared extra names into the concrete variables copied from the
//! daemon. The result feeds both the spawn (as an `EnvPolicy::clean()` plus
//! explicit sets, so exactly what was hashed is what the child sees) and the
//! process pool key (two sessions with different effective environments never
//! share a process).

use std::borrow::Cow;
use std::ffi::{OsStr, OsString};

use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV};
use fleet_harness::EnvInherit;
use fleet_proc::{EnvPolicy, SAFE_ENV_ALLOWLIST};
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

/// Compares environment variable names using ASCII folding on Windows.
pub(crate) fn env_key_eq(a: &str, b: &str) -> bool {
    env_key_eq_for(a, b, cfg!(windows))
}

fn env_key_eq_for(a: &str, b: &str, windows: bool) -> bool {
    if windows {
        a.eq_ignore_ascii_case(b)
    } else {
        a == b
    }
}

/// Compares `OsStr` environment variable names using ASCII folding on Windows.
pub(crate) fn env_key_eq_os(a: &OsStr, b: &OsStr) -> bool {
    if cfg!(windows) {
        a.as_encoded_bytes()
            .eq_ignore_ascii_case(b.as_encoded_bytes())
    } else {
        a == b
    }
}

/// Checks whether `name` starts with `prefix` using ASCII folding on Windows.
pub(crate) fn env_key_starts_with(name: &OsStr, prefix: &str) -> bool {
    env_key_starts_with_for(name, prefix, cfg!(windows))
}

fn env_key_starts_with_for(name: &OsStr, prefix: &str, windows: bool) -> bool {
    let bytes = name.as_encoded_bytes();
    if windows {
        bytes
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
    } else {
        bytes.starts_with(prefix.as_bytes())
    }
}

/// Normalizes an environment key with ASCII uppercase folding on Windows.
pub(crate) fn env_key_fold(key: &str) -> Cow<'_, str> {
    env_key_fold_for(key, cfg!(windows))
}

fn env_key_fold_for(key: &str, windows: bool) -> Cow<'_, str> {
    if windows {
        Cow::Owned(key.to_ascii_uppercase())
    } else {
        Cow::Borrowed(key)
    }
}

fn env_key_fold_bytes(key: &OsStr, windows: bool) -> Cow<'_, [u8]> {
    let bytes = key.as_encoded_bytes();
    if windows {
        Cow::Owned(bytes.to_ascii_uppercase())
    } else {
        Cow::Borrowed(bytes)
    }
}

/// Whether `name` is selected by `pattern`: an exact name, or a prefix when
/// the pattern ends in `*` (`ANTHROPIC_*`).
fn selects(pattern: &str, name: &OsStr) -> bool {
    selects_for(pattern, name, cfg!(windows))
}

fn selects_for(pattern: &str, name: &OsStr, windows: bool) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    match pattern.strip_suffix('*') {
        Some(prefix) => env_key_starts_with_for(OsStr::new(name), prefix, windows),
        None => env_key_eq_for(name, pattern, windows),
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
        if cfg!(windows) {
            picked.sort_unstable_by(|a, b| {
                env_key_fold_bytes(&a.0, true)
                    .cmp(&env_key_fold_bytes(&b.0, true))
                    .then_with(|| a.0.cmp(&b.0))
            });
        } else {
            picked.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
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
    session_identity_for(name, cfg!(windows))
}

fn session_identity_for(name: &OsStr, windows: bool) -> bool {
    [SESSION_ID_ENV, SESSION_CREDENTIAL_ENV]
        .into_iter()
        .any(|key| {
            if windows {
                name.as_encoded_bytes().eq_ignore_ascii_case(key.as_bytes())
            } else {
                name == key
            }
        })
}

fn update(hasher: &mut Sha256, vars: &[(OsString, OsString)]) {
    for (k, v) in vars {
        if session_identity(k) {
            continue;
        }
        hasher.update(env_key_fold_bytes(k, cfg!(windows)).as_ref());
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
            assert!(session_identity_for(name, true), "wrong identity casing");
            assert!(!session_identity_for(name, false));
            assert_eq!(session_identity(name), cfg!(windows));
        }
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

    #[test]
    fn ascii_fold_rules_match_windows_keys_without_unicode_merging() {
        assert!(selects_for("PATH", OsStr::new("Path"), true));
        assert!(selects_for("SYSTEMROOT", OsStr::new("SystemRoot"), true));
        assert!(selects_for(
            "ANTHROPIC_*",
            OsStr::new("anthropic_api_key"),
            true
        ));
        assert!(!selects_for("PATH", OsStr::new("Path"), false));
        assert!(!selects_for(
            "ANTHROPIC_*",
            OsStr::new("anthropic_api_key"),
            false
        ));
        assert!(!selects_for("STRAßE", OsStr::new("STRASSE"), true));
        assert!(!env_key_eq_for("STRAßE", "STRASSE", true));
        assert_ne!(
            env_key_fold_for("STRAßE", true),
            env_key_fold_for("STRASSE", true)
        );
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
