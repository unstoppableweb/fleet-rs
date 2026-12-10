//! `fleet mcp`: the fleet tools as an MCP server.

use std::fmt::Write as _;
#[cfg(unix)]
use std::fs::OpenOptions;
#[cfg(any(unix, windows))]
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context as _, Result};
use fleet_client::SpawnOptions;
use fleet_mcp::{McpOptions, bind_http, serve_stdio};
use rand::RngExt as _;
use serde::Serialize;

use crate::cli::McpArgs;
use crate::ctx::Ctx;
use crate::out::{json, line, note};

pub(crate) async fn run(ctx: &Ctx, args: McpArgs) -> Result<ExitCode> {
    let spawn = SpawnOptions {
        fleetd_bin: ctx.spawn.fleetd_bin.clone(),
        ..SpawnOptions::default()
    };
    if args.http {
        http(ctx, &args, spawn).await
    } else {
        // stdout is the protocol channel: nothing here may print to it. The
        // daemon is started on the first tool call, like any other command.
        let mut options = McpOptions::stdio(ctx.paths.clone()).spawn(spawn);
        options.connect.build_id = crate::BUILD_ID.into();
        serve_stdio(options)
            .await
            .context("serving MCP over stdio")?;
        Ok(ExitCode::SUCCESS)
    }
}

#[derive(Serialize)]
struct Listening<'a> {
    url: &'a str,
    token_file: &'a Path,
}

async fn http(ctx: &Ctx, args: &McpArgs, spawn: SpawnOptions) -> Result<ExitCode> {
    let token_file = args
        .token_file
        .clone()
        .unwrap_or_else(|| default_token_file(ctx));
    let token = new_token();
    // Bind first: a failed start must not leave a token file behind.
    let mut options = McpOptions::http(ctx.paths.clone()).spawn(spawn);
    options.connect.build_id = crate::BUILD_ID.into();
    let server = bind_http(args.addr, &token, options)
        .await
        .context("starting the HTTP MCP server")?;
    write_token(&token_file, &token)?;
    // Removed on every way out of here (error, Ctrl-C, normal return).
    let _token_guard = TokenFile(token_file.clone());
    let url = format!("http://{}/mcp", server.local_addr()?);
    if ctx.json {
        json(&Listening {
            url: &url,
            token_file: &token_file,
        })?;
    } else {
        line(&format!("fleet MCP listening on {url}"))?;
        line(&format!("bearer token file: {}", token_file.display()))?;
        note("press Ctrl-C to stop");
    }
    let shutdown = server.shutdown_token();
    tokio::spawn(async move {
        // Ctrl-C or SIGTERM: stop serving so the token file is removed.
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                Some(()) = async {
                    match term.as_mut() {
                        Some(term) => term.recv().await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        shutdown.cancel();
    });
    server.serve().await.context("serving MCP over HTTP")?;
    Ok(ExitCode::SUCCESS)
}

/// The token file of this instance: named after the process, so two
/// `fleet mcp --http` servers (and the daemon's own `mcp.token`) never
/// overwrite each other's token.
fn default_token_file(ctx: &Ctx) -> std::path::PathBuf {
    ctx.paths
        .run_dir
        .join(format!("mcp-cli-{}.token", std::process::id()))
}

/// Removes the token file when dropped: the token is only valid while this
/// server runs.
struct TokenFile(std::path::PathBuf);

impl Drop for TokenFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A fresh 256-bit token as 64 hex characters.
fn new_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    bytes.iter().fold(String::with_capacity(64), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Writes the token to `path` with mode 0600 (replacing any earlier file).
#[cfg(unix)]
fn write_token(path: &Path, token: &str) -> Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("create {}", dir.display()))?;
    }
    // Replace rather than truncate: an existing file may have looser bits.
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("replace {}", path.display())),
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    file.write_all(token.as_bytes())
        .with_context(|| format!("write {}", path.display()))
}

#[cfg(windows)]
fn write_token(path: &Path, token: &str) -> Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        fleet_core::win_fs::create_private_dir(dir)
            .with_context(|| format!("create {}", dir.display()))?;
    }
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("replace {}", path.display())),
    }
    let mut file = fleet_core::win_fs::create_private_file_new(path)
        .with_context(|| format!("create {}", path.display()))?;
    file.write_all(token.as_bytes())
        .with_context(|| format!("write {}", path.display()))
}

#[cfg(not(any(unix, windows)))]
fn write_token(_path: &Path, _token: &str) -> Result<()> {
    anyhow::bail!("private token files are not implemented on this platform")
}

#[cfg(test)]
mod tests {
    #[cfg(any(unix, windows))]
    use fleet_test_tempdir as tempfile;

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    #[cfg(any(unix, windows))]
    #[test]
    fn token_file_is_private_and_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("t.token");
        write_token(&path, "first-token-0123456789").unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_token(&path, "second-token-0123456789").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "second-token-0123456789"
        );
        #[cfg(unix)]
        {
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn tokens_are_long_and_distinct() {
        let (a, b) = (new_token(), new_token());
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }
}
