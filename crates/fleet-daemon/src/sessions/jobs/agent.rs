use std::collections::HashSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

use fleet_core::session_credential::{
    BACKGROUND_JOB_ENV, SESSION_CREDENTIAL_ENV, SessionCredential,
};
use fleet_proc::EnvPolicy;
use fleet_protocol::ErrorCode;
use fleet_protocol::response::BackgroundJob;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use super::{Action, LIFETIME, SessionManager};
use crate::ctx::{Caller, Evidence, RequestCtx};
use crate::{Kernel, ServiceError, ServiceResult};

/// The local agent API. The connection, never the command, identifies the owner.
pub enum BackgroundCommand {
    Start {
        argv: Vec<String>,
        cwd: PathBuf,
        env: Vec<(OsString, OsString)>,
        timeout: Option<Duration>,
    },
    Get(String),
    Stop(String),
}

impl std::fmt::Debug for BackgroundCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("BackgroundCommand(<redacted>)")
    }
}

fn denied() -> ServiceError {
    ServiceError::new(
        ErrorCode::Unauthorized,
        "background commands require a live local full-access session",
    )
}

impl Kernel {
    /// Starts or inspects work for the verified calling session only.
    pub async fn run_background_command(
        &self,
        ctx: &RequestCtx,
        command: BackgroundCommand,
    ) -> ServiceResult<BackgroundJob> {
        let Caller::Session(caller) = &ctx.caller else {
            return Err(denied());
        };
        let session = caller.session.ok_or_else(denied)?;
        let live = self.sessions.env.index.live(session).ok_or_else(denied)?;
        let generation = live.credential_generation.ok_or_else(denied)?;
        match caller.evidence {
            Evidence::Both if ctx.tool_credential_generation == Some(generation) => (),
            Evidence::Tree if ctx.tool_credential_generation.is_none() => (),
            _ => return Err(denied()),
        }
        let action = match command {
            BackgroundCommand::Start {
                argv,
                cwd,
                env,
                timeout,
            } => {
                let credential = self
                    .deps
                    .credentials
                    .job_credential(session, generation)
                    .ok_or_else(denied)?;
                let mut mask = Mask::default();
                mask.session(&credential);
                let pool = &self.sessions.env.jobs;
                mask.digests.extend(pool.socket_token.get().copied());
                mask.digests.extend(pool.mcp_token.get().copied());
                mask.digests
                    .extend(self.broker.routes().job_route_digest(session));
                let route = self.deps.endpoints.job_route_token(session);
                Action::Start(
                    argv,
                    Some(Box::new(move || {
                        let mut launch =
                            Launch::agent(cwd, &env, timeout.unwrap_or(LIFETIME), mask)?;
                        if let Some(token) = route {
                            launch.mask.add(token.expose());
                        }
                        Ok(launch)
                    })),
                )
            }
            BackgroundCommand::Get(id) => Action::Get(id),
            BackgroundCommand::Stop(id) => Action::Stop(id),
        };
        self.sessions
            .request_job(&self.reach, &ctx.caller, session, Some(generation), action)
            .await
    }
}

impl SessionManager {
    pub(crate) fn mask_socket_token(&self, token: &str) {
        let _ = self
            .env
            .jobs
            .socket_token
            .set(Sha256::digest(token.as_bytes()).into());
    }

    /// Record the external HTTP MCP bearer digest before accepting commands.
    pub fn mask_mcp_token(&self, token: &str) {
        let _ = self
            .env
            .jobs
            .mcp_token
            .set(Sha256::digest(token.as_bytes()).into());
    }
}

pub(super) struct Launch {
    pub(super) cwd: PathBuf,
    pub(super) env: EnvPolicy,
    pub(super) limit: Duration,
    pub(super) mask: Mask,
    pub(super) agent: bool,
}

impl Launch {
    pub(super) fn legacy(cwd: PathBuf) -> Self {
        Self {
            cwd,
            env: EnvPolicy::clean().set("PATH", "/usr/bin:/bin"),
            limit: LIFETIME,
            mask: Mask::default(),
            agent: false,
        }
    }

    pub(super) fn agent(
        cwd: PathBuf,
        env: &[(OsString, OsString)],
        limit: Duration,
        mask: Mask,
    ) -> ServiceResult<Self> {
        let invalid =
            || ServiceError::invalid("invalid background command environment or working directory");
        if limit.is_zero() || limit > Duration::from_hours(4) {
            return Err(ServiceError::invalid(
                "background command timeout must be positive and at most 4 hours",
            ));
        }
        if !cwd.is_absolute() || cwd.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(invalid());
        }
        let size = env
            .iter()
            .fold(cwd.as_os_str().len(), |size, (name, value)| {
                size.saturating_add(name.len() + value.len() + 2)
            });
        if size > 256 * 1024 {
            return Err(invalid());
        }
        let mut names = HashSet::with_capacity(env.len());
        let mut policy = EnvPolicy::clean();
        for (name, value) in env {
            let key = name.as_encoded_bytes();
            let bytes = value.as_encoded_bytes();
            if key.is_empty()
                || key.contains(&b'=')
                || key.contains(&0)
                || bytes.contains(&0)
                || !names.insert(name)
            {
                return Err(invalid());
            }
            if name != SESSION_CREDENTIAL_ENV
                && name != BACKGROUND_JOB_ENV
                && !mask.contains(key)
                && !mask.contains(bytes)
            {
                policy = policy.set(name, value);
            }
        }
        Ok(Self {
            cwd,
            env: policy.set(BACKGROUND_JOB_ENV, "1"),
            limit,
            mask,
            agent: true,
        })
    }
}

#[derive(Default)]
pub(super) struct Mask {
    values: Vec<Zeroizing<String>>,
    digests: Vec<[u8; 32]>,
}

impl Mask {
    pub(super) fn session(&mut self, credential: &SessionCredential) {
        self.values.push(Zeroizing::new(credential.to_env_value()));
        self.values.push(Zeroizing::new(
            data_encoding::HEXLOWER.encode(credential.secret()),
        ));
    }

    pub(super) fn add(&mut self, value: &str) {
        self.values.push(Zeroizing::new(value.to_owned()));
    }

    fn token(&self, bytes: &[u8]) -> bool {
        !self.digests.is_empty()
            && bytes.iter().all(u8::is_ascii_hexdigit)
            && self.digests.contains(&Sha256::digest(bytes).into())
    }

    pub(super) fn contains(&self, bytes: &[u8]) -> bool {
        self.values.iter().any(|value| {
            bytes
                .windows(value.len())
                .any(|part| part == value.as_bytes())
        }) || bytes.windows(64).any(|part| self.token(part))
    }

    pub(super) fn apply(&self, mut text: String) -> String {
        for value in &self.values {
            text = text.replace(value.as_str(), "[redacted]");
        }
        if !self.digests.is_empty() {
            let mut offset = 0;
            while let Some(index) = text.as_bytes()[offset..]
                .windows(64)
                .position(|part| self.token(part))
            {
                let start = offset + index;
                text.replace_range(start..start + 64, "[redacted]");
                offset = start + "[redacted]".len();
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_matching_uses_exact_digests_across_text_boundaries() {
        let token = crate::server::new_token();
        let mut mask = Mask::default();
        mask.digests.push(Sha256::digest(token.as_bytes()).into());
        let other = "c".repeat(64);
        let text = format!("🔒{token}{token}a{other}");
        assert!(mask.contains(text.as_bytes()));
        assert!(!mask.contains(other.as_bytes()));
        let masked = mask.apply(text) == format!("🔒[redacted][redacted]a{other}");
        assert!(masked);
    }
}
