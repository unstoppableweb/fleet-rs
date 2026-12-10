//! The environment an agent process inherits from the daemon.
//!
//! [`InheritedEnv::resolve`] turns a session's [`EnvInherit`] policy plus the
//! agent's declared extra names into the concrete variables copied from the
//! daemon. The result feeds both the spawn (as an `EnvPolicy::clean()` plus
//! explicit sets, so exactly what was hashed is what the child sees) and the
//! process pool key (two sessions with different effective environments never
//! share a process).

use std::ffi::{OsStr, OsString};

use fleet_harness::EnvInherit;
use fleet_proc::{EnvPolicy, SAFE_ENV_ALLOWLIST};
use sha2::{Digest as _, Sha256};

/// Whether `name` is selected by `pattern`: an exact name, or a prefix when
/// the pattern ends in `*` (`ANTHROPIC_*`).
fn selects(pattern: &str, name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    #[cfg(windows)]
    {
        match pattern.strip_suffix('*') {
            Some(prefix) => name
                .get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(prefix)),
            None => name.eq_ignore_ascii_case(pattern),
        }
    }
    #[cfg(not(windows))]
    {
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
                    SAFE_ENV_ALLOWLIST.iter().any(|safe| selects(safe, name))
                        || agent_extra
                            .iter()
                            .chain(user_extra)
                            .any(|pattern| selects(pattern, name))
                })
                .collect(),
        };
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

fn update(hasher: &mut Sha256, vars: &[(OsString, OsString)]) {
    for (k, v) in vars {
        hasher.update(k.as_encoded_bytes());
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
    let edits = crate::driver::launch_env(agent, session.endpoint.as_ref(), &session.env)?;
    Ok(crate::connection::spawn_spec(agent, &inherited, &edits)
        .env_policy()
        .clone())
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn antigravity_spawn_uses_a_clean_environment_by_default() {
        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        use fleet_harness::SessionSpec;

        let agent = crate::agents::AcpAgentConfig::antigravity(
            "agy",
            std::path::Path::new("fleet-home"),
            "fleet-home/acp/antigravity",
            Some("fleet-home/acp/antigravity-routed"),
            false,
        );
        let mut session = SessionSpec::new(SessionId::new(), HarnessKind::Acp, ".".into());
        session
            .env
            .push(("PATH".into(), Some("session-path".into())));
        let session_patterns = match &session.env_inherit {
            EnvInherit::Minimal => &[][..],
            EnvInherit::MinimalPlus(patterns) => patterns.as_slice(),
            EnvInherit::All => panic!("the default session inherits the full environment"),
        };
        for pattern in SAFE_ENV_ALLOWLIST
            .iter()
            .copied()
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
        let ambient = [
            "PATH",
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
        ]
        .into_iter()
        .map(|name| (name.into(), "synthetic".into()));
        let inherited =
            InheritedEnv::resolve_from(&session.env_inherit, &agent.env_inherit, ambient);
        let edits =
            crate::driver::launch_env(&agent, session.endpoint.as_ref(), &session.env).unwrap();
        let spawn = crate::connection::spawn_spec(&agent, &inherited, &edits);
        assert_eq!(
            spawn.env_policy(),
            &EnvPolicy::clean()
                .set("PATH", "synthetic")
                .set("PATH", "session-path")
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
    fn windows_selection_matches_env_names_case_insensitively() {
        let ambient = [
            ("Path", r"C:\Windows\System32"),
            ("SystemRoot", r"C:\Windows"),
            ("ComSpec", r"C:\Windows\System32\cmd.exe"),
            ("claude_config_dir", r"C:\Users\example\.claude"),
            ("SECRET_TOKEN", "should-not-pass"),
        ]
        .into_iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)));
        let inherited =
            InheritedEnv::resolve_from(&EnvInherit::Minimal, &["CLAUDE_*".to_owned()], ambient);
        assert_eq!(
            inherited.names(),
            ["ComSpec", "Path", "SystemRoot", "claude_config_dir"]
        );
    }
}
