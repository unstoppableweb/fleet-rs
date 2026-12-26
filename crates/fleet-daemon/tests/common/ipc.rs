//! Cross-platform IPC connection helpers for daemon integration tests.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test binary uses a different subset of this shared module"
)]

use std::io;
use std::path::{Path, PathBuf};

use fleet_daemon::Paths;

#[cfg(unix)]
pub type IpcStream = tokio::net::UnixStream;

#[cfg(windows)]
pub type IpcStream = tokio::net::windows::named_pipe::NamedPipeClient;

#[cfg(windows)]
const SECURITY_SQOS_IDENTIFICATION: u32 = 0x0011_0000;
#[cfg(windows)]
const ERROR_PIPE_BUSY: i32 = 231;

/// Returns the IPC endpoint path for `paths`.
#[cfg_attr(
    unix,
    allow(
        clippy::unnecessary_wraps,
        reason = "Windows reads discovery or pipe-name files"
    )
)]
pub fn endpoint(paths: &Paths) -> io::Result<PathBuf> {
    #[cfg(unix)]
    {
        Ok(paths.socket.clone())
    }
    #[cfg(windows)]
    {
        match std::fs::read(&paths.discovery) {
            Ok(bytes) => {
                let disc: fleet_daemon::server::Discovery = serde_json::from_slice(&bytes)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
                Ok(disc.socket)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let text = std::fs::read_to_string(&paths.pipe_name)?;
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "empty pipe name",
                    ));
                }
                Ok(PathBuf::from(trimmed))
            }
            Err(err) => Err(err),
        }
    }
}

/// Attempts a single IPC connection without busy-retry.
#[cfg_attr(
    windows,
    allow(clippy::unused_async, reason = "async on Unix for UnixStream::connect")
)]
pub async fn connect_once(endpoint: &Path) -> io::Result<IpcStream> {
    #[cfg(unix)]
    {
        tokio::net::UnixStream::connect(endpoint).await
    }
    #[cfg(windows)]
    {
        let mut opts = tokio::net::windows::named_pipe::ClientOptions::new();
        opts.security_qos_flags(SECURITY_SQOS_IDENTIFICATION);
        opts.open(endpoint)
    }
}

/// Connects to `endpoint`, retrying `ERROR_PIPE_BUSY` on Windows.
pub async fn connect(endpoint: &Path) -> io::Result<IpcStream> {
    #[cfg(unix)]
    {
        connect_once(endpoint).await
    }
    #[cfg(windows)]
    {
        use std::time::Duration;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut delay = Duration::from_millis(5);
        loop {
            match connect_once(endpoint).await {
                Ok(client) => return Ok(client),
                Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(err);
                    }
                    tokio::time::sleep_until((now + delay).min(deadline)).await;
                    if tokio::time::Instant::now() >= deadline {
                        return Err(err);
                    }
                    delay = (delay * 2).min(Duration::from_millis(25));
                }
                Err(err) => return Err(err),
            }
        }
    }
}

/// Resolves the IPC endpoint from `paths` and connects to it.
pub async fn connect_paths(paths: &Paths) -> io::Result<IpcStream> {
    let target = endpoint(paths)?;
    connect(&target).await
}
