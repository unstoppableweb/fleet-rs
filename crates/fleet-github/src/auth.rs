//! Resolve credentials without putting them in arguments, diagnostics or logs.
use std::{fmt, path::PathBuf, process::Stdio, time::Duration};

use async_trait::async_trait;
use tokio::process::Command;

/// An in-memory secret. Formatting always redacts its contents.
#[derive(Clone, PartialEq, Eq)]
pub struct Token(String);
impl Token {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
    /// Access only when constructing the sensitive Authorization header.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}
impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(***)")
    }
}
impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(***)")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthState {
    Ready,
    NoToken,
    Rejected,
}

/// Credential errors deliberately discard subprocess output and OS diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("GitHub credential helper timed out")]
    Timeout,
    #[error("GitHub credential helper could not run")]
    Unavailable,
    #[error("GitHub credential helper returned invalid output")]
    InvalidOutput,
}

#[async_trait]
pub trait TokenSource: Send + Sync {
    async fn token(&self) -> Result<Option<Token>, AuthError>;
}

/// Uses GitHub CLI's credential store. Construction performs no I/O.
#[derive(Debug, Clone)]
pub struct GhCli {
    executable: PathBuf,
    timeout: Duration,
}
impl Default for GhCli {
    fn default() -> Self {
        Self {
            executable: "gh".into(),
            timeout: Duration::from_secs(10),
        }
    }
}
impl GhCli {
    pub fn new() -> Self {
        Self::default()
    }
    /// Explicit executable injection avoids modifying the process environment in tests.
    pub fn with_executable(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            ..Self::default()
        }
    }
}
#[async_trait]
impl TokenSource for GhCli {
    async fn token(&self) -> Result<Option<Token>, AuthError> {
        // Canopy lib/github-auth.ts:138-160: capture stdout, suppress stderr,
        // bound execution to ten seconds; the credential never enters argv.
        let mut command = Command::new(&self.executable);
        command
            .args(["auth", "token", "--hostname", "github.com"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            command.creation_flags(CREATE_NO_WINDOW);
        }
        let child = match command.spawn() {
            Ok(child) => child,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(AuthError::Unavailable),
        };
        let output = tokio::time::timeout(self.timeout, child.wait_with_output())
            .await
            .map_err(|_| AuthError::Timeout)?
            .map_err(|_| AuthError::Unavailable)?;
        if !output.status.success() {
            return Ok(None);
        }
        let value = String::from_utf8(output.stdout).map_err(|_| AuthError::InvalidOutput)?;
        let value = value.trim();
        if value.is_empty() {
            return Ok(None);
        }
        if value
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(AuthError::InvalidOutput);
        }
        Ok(Some(Token::new(value)))
    }
}

/// A fixed credential source for isolated callers and tests.
#[derive(Debug, Clone)]
pub struct StaticToken(pub Option<Token>);
#[async_trait]
impl TokenSource for StaticToken {
    async fn token(&self) -> Result<Option<Token>, AuthError> {
        Ok(self.0.clone())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test fixtures")]
mod tests {
    use super::*;
    #[test]
    fn secret_formatting_is_redacted() {
        let token = Token::new("synthetic-credential");
        assert_eq!(format!("{token:?}"), "Token(***)");
        assert_eq!(format!("{token}"), "Token(***)");
    }
    #[tokio::test]
    async fn missing_helper_has_no_token() {
        assert_eq!(
            GhCli::with_executable("/nonexistent/fleet-test-gh")
                .token()
                .await
                .unwrap(),
            None
        );
    }
    /// Writes an executable helper. Its first exec is paid here, not inside
    /// the call a test times: macOS checks a fresh executable, and Linux refuses
    /// (ETXTBSY) while a fork from another test still holds the file open for
    /// writing, so the warm-up retries until that fork has exec'd.
    #[cfg(unix)]
    fn script(contents: &str, timeout: Duration) -> (tempfile::TempDir, GhCli) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gh");
        let contents = contents.replacen(
            "#!/bin/sh\n",
            "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n",
            1,
        );
        std::fs::write(&path, contents).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        for attempt in 0..500 {
            match std::process::Command::new(&path)
                .arg("__warm_up__")
                .status()
            {
                Err(e) if e.raw_os_error() == Some(26) => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                other => {
                    other.unwrap();
                    break;
                }
            }
            // Reached only after an ETXTBSY retry: the last attempt has failed too.
            assert!(
                attempt < 499,
                "{} stayed busy (ETXTBSY) for 5 s",
                path.display()
            );
        }
        (
            dir,
            GhCli {
                executable: path,
                timeout,
            },
        )
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn helper_arguments_and_failure() {
        // The short timeout is tested separately (`timeout_kills_helper`); here
        // the budget is a hang guard for a loaded host, which can start a shell
        // helper slowly.
        let (dir, cli) = script(
            "#!/bin/sh\n[ \"$*\" = 'auth token --hostname github.com' ] || exit 1\nprintf synthetic-test-credential\n",
            Duration::from_secs(30),
        );
        assert_eq!(
            cli.token().await.unwrap(),
            Some(Token::new("synthetic-test-credential"))
        );
        drop(dir);
        let (_dir, cli) = script("#!/bin/sh\nexit 1\n", Duration::from_secs(30));
        assert_eq!(cli.token().await.unwrap(), None);
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_helper() {
        let (_dir, cli) = script("#!/bin/sh\nexec sleep 30\n", Duration::from_millis(20));
        assert_eq!(cli.token().await, Err(AuthError::Timeout));
    }
}
