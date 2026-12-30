use std::path::PathBuf;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::session_credential::BACKGROUND_JOB_ENV;
use fleet_harness::endpoint::GatewayEnvNames;
use fleet_proc::EnvPolicy;
use fleet_protocol::ErrorCode;
use fleet_protocol::response::BackgroundJob;

use super::{Action, BackgroundCommand, Inspection, JobAccess, LIFETIME, SessionManager};
use crate::ctx::{Caller, RequestCtx};
use crate::worktrees::ledger::KeyGuard;
use crate::{DaemonConfig, Kernel, ServiceError, ServiceResult};

impl Kernel {
    pub async fn run_background_command(
        &self,
        ctx: &RequestCtx,
        command: BackgroundCommand,
    ) -> ServiceResult<BackgroundJob> {
        let session = ctx.caller.session().copied().ok_or_else(|| {
            ServiceError::new(
                ErrorCode::Unauthorized,
                "background commands require a live local full-access session",
            )
        })?;
        let action = match command {
            BackgroundCommand::Start {
                argv,
                cwd,
                path,
                timeout,
            } => {
                let launch = Launch::agent(
                    cwd,
                    &self.deps.config,
                    path.as_deref(),
                    timeout.unwrap_or(LIFETIME),
                )?;
                Action::Start(argv, Some(Box::new(launch)))
            }
            BackgroundCommand::Get(id) => Action::Inspect(Inspection::Get(id)),
            BackgroundCommand::Stop(id) => Action::Inspect(Inspection::Stop(id)),
        };
        match self
            .sessions
            .request_job(&self.reach, ctx, session, true, action)
            .await?
        {
            fleet_protocol::ResponseBody::BackgroundJob(job) => Ok(job),
            _ => unreachable!("agent commands return one job"),
        }
    }
}

impl SessionManager {
    /// Refuses a start by a delegate, whose parent would get its report too early, and in a
    /// chat with input from outside. Such input waits for the lock until the process runs.
    pub(super) async fn job_origin(
        &self,
        caller: &Caller,
        session: SessionId,
    ) -> ServiceResult<Option<KeyGuard>> {
        if caller.is_person() {
            return Ok(None);
        }
        let refused = |text| Err(ServiceError::new(ErrorCode::Unauthorized, text));
        let row = self.get(session).await?;
        if row.parent.is_some() {
            return refused(
                "A delegate cannot start a background command. Run the command in your turn.",
            );
        }
        let remote = self.env.deps.canopy.remote_control();
        let lock = remote.root_lock(row.root).await;
        if remote.is_external_root(row.root).await? {
            return refused(
                "This chat has input from outside this computer, so Fleet starts no background \
                 command here. Run the command in your turn, or ask the person to start a new \
                 chat in the Fleet app.",
            );
        }
        Ok(Some(lock))
    }
}

pub(super) struct Launch {
    pub(super) checkout: Option<std::sync::Arc<super::super::env::Hold>>,
    pub(super) origin: Option<KeyGuard>,
    pub(super) cwd: PathBuf,
    pub(super) env: EnvPolicy,
    pub(super) removals: Option<GatewayEnvNames>,
    pub(super) limit: Duration,
    pub(super) access: JobAccess,
    pub(super) agent: bool,
    #[cfg(feature = "test-support")]
    pub(super) pause: Option<(
        fleet_core::SessionId,
        std::sync::Arc<super::super::env::TestPause>,
    )>,
}

impl Launch {
    pub(super) fn legacy(cwd: PathBuf) -> Self {
        Self {
            checkout: None,
            origin: None,
            cwd,
            env: EnvPolicy::clean().set("PATH", "/usr/bin:/bin"),
            removals: None,
            limit: LIFETIME,
            access: JobAccess::Local,
            agent: false,
            #[cfg(feature = "test-support")]
            pause: None,
        }
    }

    pub(super) fn agent(
        cwd: PathBuf,
        config: &DaemonConfig,
        path: Option<&str>,
        limit: Duration,
    ) -> ServiceResult<Self> {
        if limit.is_zero() || limit > Duration::from_hours(4) {
            return Err(ServiceError::invalid(
                "background command timeout must be positive and at most 4 hours",
            ));
        }
        #[cfg(windows)]
        fleet_core::check_local_path(&cwd, true, true)
            .map_err(|e| ServiceError::invalid(e.to_string()))?;
        if !cwd.is_absolute() {
            return Err(ServiceError::invalid(
                "background commands require an absolute working directory",
            ));
        }
        let mut env = match config.agent_build.env_inherit() {
            fleet_harness::EnvInherit::MinimalPlus(extra) => EnvPolicy::allowlist(
                fleet_proc::SAFE_ENV_ALLOWLIST
                    .iter()
                    .copied()
                    .chain(extra.iter().map(String::as_str)),
            ),
            _ => EnvPolicy::safe_defaults(),
        };
        for (name, value) in &config.agent_env {
            if name.starts_with("FLEET_") || name == "CLAUDE_ENV_FILE" {
                continue;
            }
            env = match value {
                Some(value) => env.set(name, value),
                None => env.remove(name),
            };
        }
        if let Some(path) = path {
            let invalid = || {
                ServiceError::invalid(
                    "PATH must contain an absolute directory and be at most 16 KiB",
                )
            };
            if path.len() > 16 * 1024 || path.contains('\0') {
                return Err(invalid());
            }
            let path = std::env::join_paths(
                std::env::split_paths(path).filter(|entry| entry.is_absolute()),
            )
            .map_err(|_| invalid())?;
            if path.is_empty() {
                return Err(invalid());
            }
            env = env.set("PATH", path);
        } else {
            env = env.with_harness_path();
        }
        Ok(Self {
            env: env.set(BACKGROUND_JOB_ENV, "1"),
            limit,
            agent: true,
            ..Self::legacy(cwd)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn background_command_cwd_checks_windows_and_keeps_non_windows() {
        let (cfg, lim) = (DaemonConfig::default(), Duration::from_secs(60));
        #[cfg(windows)]
        for r in r"\\s\sh|UNC,https://tok@h/r|not a URL,C:\w\r.|dot or space".split(',') {
            let (raw, want) = r.split_once('|').unwrap();
            let e = Launch::agent(raw.into(), &cfg, None, lim).err().unwrap();
            let m = &e.message;
            assert!(e.code == ErrorCode::InvalidRequest && m.contains(want));
            assert!(["tok", r"\s\", r"\r"].iter().all(|s| !m.contains(s)));
        }
        #[cfg(not(windows))]
        assert!(Launch::agent("/tmp/a@b:1.".into(), &cfg, None, lim).is_ok());
    }
}
