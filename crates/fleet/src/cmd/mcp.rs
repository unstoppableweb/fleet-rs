//! `fleet serve mcp`: the fleet tools as an MCP server.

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
    let shutdown = server.shutdown_token();
    // Register OS shutdown signals before publishing the token file so Ctrl-C
    // during startup cancels cleanly and drops the token guard.
    register_shutdown_signals(shutdown.clone())?;
    // Removed on every way out of here (error, Ctrl-C, normal return).
    let Some(_token_guard) = publish_token_if_active(&token_file, &token, &shutdown, || {})? else {
        return Ok(ExitCode::SUCCESS);
    };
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
    server.serve().await.context("serving MCP over HTTP")?;
    Ok(ExitCode::SUCCESS)
}

fn register_shutdown_signals(shutdown: tokio_util::sync::CancellationToken) -> Result<()> {
    #[cfg(unix)]
    {
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .context("registering SIGINT handler")?;
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::spawn(async move {
            tokio::select! {
                _ = sigint.recv() => {}
                Some(()) = async {
                    match sigterm.as_mut() {
                        Some(term) => term.recv().await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            shutdown.cancel();
        });
    }
    #[cfg(windows)]
    {
        let mut ctrl_c = tokio::signal::windows::ctrl_c().context("registering Ctrl-C handler")?;
        tokio::spawn(async move {
            let _ = ctrl_c.recv().await;
            shutdown.cancel();
        });
    }
    #[cfg(not(any(unix, windows)))]
    {
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            shutdown.cancel();
        });
    }
    Ok(())
}

fn publish_token_if_active(
    path: &Path,
    token: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    after_publish: impl FnOnce(),
) -> Result<Option<TokenFile>> {
    if shutdown.is_cancelled() {
        return Ok(None);
    }
    let guard = publish_token(path, token)?;
    after_publish();
    if shutdown.is_cancelled() {
        drop(guard);
        return Ok(None);
    }
    Ok(Some(guard))
}

/// The token file of this instance: named after the process, so two
/// `fleet serve mcp --http` servers (and the daemon's own `mcp.token`) never
/// overwrite each other's token.
fn default_token_file(ctx: &Ctx) -> std::path::PathBuf {
    ctx.paths
        .run_dir
        .join(format!("mcp-cli-{}.token", std::process::id()))
}

/// Removes the token file when dropped: the token is only valid while this
/// server runs.
#[derive(Debug)]
struct TokenFile {
    path: std::path::PathBuf,
    #[cfg(windows)]
    published_id: fleet_core::win_fs::StableFileId,
}

impl Drop for TokenFile {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            let _ = remove_published_token_file(&self.path, self.published_id);
        }
        #[cfg(not(windows))]
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(not(windows))]
fn publish_token(path: &Path, token: &str) -> Result<TokenFile> {
    write_token(path, token)?;
    Ok(TokenFile {
        path: path.to_path_buf(),
    })
}

#[cfg(windows)]
fn publish_token(path: &Path, token: &str) -> Result<TokenFile> {
    let published = write_token(path, token)?;
    Ok(TokenFile {
        path: published.path,
        published_id: published.id,
    })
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
#[derive(Debug)]
struct PublishedToken {
    path: std::path::PathBuf,
    id: fleet_core::win_fs::StableFileId,
}

#[cfg(windows)]
fn reject_invalid_token_leaf(path: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    let Some(&last) = wide.last() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "token file path is empty",
        ));
    };
    if last == u16::from(b'\\') || last == u16::from(b'/') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("token file path ends with a separator: {}", path.display()),
        ));
    }
    if last == u16::from(b'.') || last == u16::from(b' ') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "token file path ends with a dot or space: {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn remove_published_token_file(
    path: &Path,
    published_id: fleet_core::win_fs::StableFileId,
) -> std::io::Result<()> {
    use fleet_core::win_fs;

    let (parent, leaf) =
        win_fs::retry_sharing_with(|| win_fs::open_parent_and_leaf_no_follow(path), |_| {})?;
    let file = win_fs::retry_sharing_with(
        || {
            win_fs::open_child_no_follow(
                parent.dir(),
                &leaf,
                win_fs::DELETE | win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                win_fs::SHARE_ALL,
                win_fs::ChildDisposition::OpenExisting,
                win_fs::ChildKind::File,
            )
        },
        |_| {},
    )?;
    let current_id = win_fs::file_identity(&file)?.stable_id()?;
    if current_id == published_id {
        win_fs::delete_handle(&file)?;
    }
    drop((file, parent));
    Ok(())
}

#[cfg(windows)]
fn write_token(path: &Path, token: &str) -> Result<PublishedToken> {
    write_token_with(path, token, |file, bytes| {
        file.write_all(bytes)?;
        file.sync_all()
    })
}

#[cfg(windows)]
fn write_token_with(
    path: &Path,
    token: &str,
    write_fn: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
) -> Result<PublishedToken> {
    write_token_with_hooks(path, token, || {}, write_fn)
}

#[cfg(windows)]
fn write_token_with_hooks(
    path: &Path,
    token: &str,
    before_create_dir: impl FnOnce(),
    write_fn: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
) -> Result<PublishedToken> {
    use fleet_core::{win_fs, win_ipc_acl};

    reject_invalid_token_leaf(path)?;
    let abs = std::path::absolute(path).with_context(|| format!("resolve {}", path.display()))?;
    let dir = abs
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .with_context(|| format!("token file {} has no parent directory", path.display()))?;
    let leaf = abs
        .file_name()
        .filter(|n| !n.is_empty())
        .with_context(|| format!("token file {} has no file name", path.display()))?;

    // Keep an existing or concurrently created parent directory's DACL intact;
    // apply an owner-only DACL only to directories newly created by Fleet.
    let parent =
        match win_fs::retry_sharing_with(|| win_fs::open_dir_walk_pinned_no_follow(dir), |_| {}) {
            Ok(parent) => parent,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                before_create_dir();
                win_ipc_acl::create_missing_private_dirs(dir)
                    .with_context(|| format!("create {}", dir.display()))?;
                win_fs::retry_sharing_with(|| win_fs::open_dir_walk_pinned_no_follow(dir), |_| {})
                    .with_context(|| format!("open {}", dir.display()))?
            }
            Err(err) => return Err(err).with_context(|| format!("open {}", dir.display())),
        };

    let tmp_name = format!(
        ".mcp-token-{}-{:016x}.tmp",
        std::process::id(),
        rand::rng().random::<u64>()
    );
    let tmp_path = dir.join(&tmp_name);
    let mut file = win_ipc_acl::create_private_file_new(&tmp_path)
        .with_context(|| format!("create {}", tmp_path.display()))?;

    if let Err(err) = write_fn(&mut file, token.as_bytes()) {
        let err = win_fs::delete_handle_on_error(&file, err);
        drop(file);
        return Err(err).with_context(|| format!("write {}", path.display()));
    }
    let published_id = match win_fs::file_identity(&file).and_then(|id| id.stable_id()) {
        Ok(id) => id,
        Err(err) => {
            let err = win_fs::delete_handle_on_error(&file, err);
            drop(file);
            return Err(err).with_context(|| format!("identify {}", path.display()));
        }
    };
    if let Err(err) = win_fs::rename_handle_to(&file, parent.dir(), leaf, true) {
        let err = win_fs::delete_handle_on_error(&file, err);
        drop(file);
        return Err(err).with_context(|| format!("publish {}", path.display()));
    }
    drop((file, parent));
    Ok(PublishedToken {
        path: abs,
        id: published_id,
    })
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

    #[cfg(unix)]
    #[test]
    fn token_file_is_private_and_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("t.token");
        write_token(&path, "first-token-0123456789").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_token(&path, "second-token-0123456789").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "second-token-0123456789"
        );
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(windows)]
    #[test]
    fn windows_token_file_is_private_and_replaced() {
        use std::io::Read as _;

        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        let path = run_dir.join("t.token");

        write_token(&path, "first-token-0123456789").unwrap();
        let mut first = fleet_core::win_ipc_acl::open_private_read(&path).unwrap();
        let mut content = String::new();
        first.read_to_string(&mut content).unwrap();
        drop(first);
        assert_eq!(content, "first-token-0123456789");

        write_token(&path, "second-token-0123456789").unwrap();
        let mut second = fleet_core::win_ipc_acl::open_private_read(&path).unwrap();
        content.clear();
        second.read_to_string(&mut content).unwrap();
        drop(second);
        assert_eq!(content, "second-token-0123456789");

        let entries: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("t.token")]);
    }

    #[cfg(windows)]
    #[test]
    fn windows_token_write_and_rename_errors_clean_up_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        let path = run_dir.join("t.token");

        write_token(&path, "initial-token").unwrap();
        let err = write_token_with(&path, "new-token", |_, _| {
            Err(std::io::Error::other("simulated write failure"))
        })
        .unwrap_err();
        assert!(format!("{err:#}").contains("simulated write failure"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "initial-token");
        let entries: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("t.token")]);

        let target_dir = run_dir.join("dir-target");
        std::fs::create_dir(&target_dir).unwrap();
        assert!(write_token(&target_dir, "blocked-token").is_err());
        let leftovers: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(".mcp-token-"))
            .collect();
        assert!(leftovers.is_empty(), "temp files remained: {leftovers:?}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_existing_parent_dir_dacl_is_not_rewritten() {
        use std::io::Read as _;

        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let unique = format!(
            "fleet-mcp-dacl-{}-{:016x}",
            std::process::id(),
            rand::rng().random::<u64>()
        );
        let existing_dir = std::env::temp_dir().join(unique);
        std::fs::create_dir(&existing_dir).unwrap();
        let _cleanup = TempDirGuard(existing_dir.clone());

        let before = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&before, true).is_err(),
            "existing directory under temp must start with inherited non-owner-only DACL"
        );
        drop(before);

        let token_path = existing_dir.join("t.token");
        let guard = publish_token(&token_path, "existing-dir-token").unwrap();

        let mut reader = fleet_core::win_ipc_acl::open_private_read(&token_path).unwrap();
        let mut content = String::new();
        reader.read_to_string(&mut content).unwrap();
        drop(reader);
        assert_eq!(content, "existing-dir-token");

        let after_publish = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&after_publish, true).is_err(),
            "publishing into an existing directory must not replace its DACL"
        );
        drop(after_publish);

        let err = write_token_with(&token_path, "failing-token", |_, _| {
            Err(std::io::Error::other("simulated error"))
        });
        assert!(err.is_err());
        let after_fail = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&after_fail, true).is_err(),
            "failed write must leave existing directory DACL untouched"
        );
        drop(after_fail);
        drop(guard);

        let new_sub = existing_dir.join("new-sub");
        let nested_token = new_sub.join("t.token");
        let nested_guard = publish_token(&nested_token, "nested-dir-token").unwrap();
        let sub_handle = fleet_core::win_fs::open_dir_walk_no_follow(&new_sub).unwrap();
        fleet_core::win_ipc_acl::verify_private_handle(&sub_handle, true)
            .expect("newly created directory must have an owner-only DACL");
        drop(sub_handle);

        let parent_after_nested =
            fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&parent_after_nested, true).is_err(),
            "ancestor directory DACL must remain unchanged when creating a child dir"
        );
        drop(parent_after_nested);
        drop(nested_guard);
    }

    #[cfg(windows)]
    #[test]
    fn windows_token_drop_guard_does_not_remove_replaced_file() {
        use std::io::Read as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("shared.token");

        let guard1 = publish_token(&path, "token-1").unwrap();
        let guard2 = publish_token(&path, "token-2").unwrap();

        drop(guard1);
        let mut reader = fleet_core::win_ipc_acl::open_private_read(&path).unwrap();
        let mut content = String::new();
        reader.read_to_string(&mut content).unwrap();
        drop(reader);
        assert_eq!(content, "token-2");

        drop(guard2);
        assert!(
            !path.exists(),
            "dropping the active publisher must remove the token file"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_separator_token_file_is_rejected_without_creating_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let missing_dir = dir.path().join("never-created");
        let canon_root = std::fs::canonicalize(dir.path()).unwrap();

        let mut trailing_bs = missing_dir.join("tok").into_os_string();
        trailing_bs.push("\\");
        let mut trailing_fs = missing_dir.join("tok").into_os_string();
        trailing_fs.push("/");
        let mut verbatim_bs = canon_root
            .join("never-created")
            .join("tok")
            .into_os_string();
        verbatim_bs.push("\\");

        for raw in [trailing_bs, trailing_fs, verbatim_bs] {
            let candidate = std::path::PathBuf::from(raw);
            let err = publish_token(&candidate, "rejected-token").unwrap_err();
            let io_err = err
                .downcast_ref::<std::io::Error>()
                .expect("expected io::Error cause");
            assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
            assert!(
                !missing_dir.exists(),
                "directory must not be created for rejected path {}",
                candidate.display()
            );
        }
    }

    #[test]
    fn tokens_are_long_and_distinct() {
        let (a, b) = (new_token(), new_token());
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn startup_cancellation_skips_or_cleans_up_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("cancel.token");

        let pre_cancelled = tokio_util::sync::CancellationToken::new();
        pre_cancelled.cancel();
        let skipped = publish_token_if_active(&path, "skip-tok", &pre_cancelled, || {}).unwrap();
        assert!(skipped.is_none());
        assert!(!path.exists());

        let during = tokio_util::sync::CancellationToken::new();
        let cancel_on_publish = during.clone();
        let cleaned = publish_token_if_active(&path, "during-tok", &during, move || {
            cancel_on_publish.cancel();
        })
        .unwrap();
        assert!(cleaned.is_none());
        assert!(!path.exists());

        let active = tokio_util::sync::CancellationToken::new();
        let guard = publish_token_if_active(&path, "active-tok", &active, || {})
            .unwrap()
            .expect("active startup publishes token");
        assert!(path.exists());
        drop(guard);
        assert!(!path.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_create_race_does_not_rewrite_concurrent_parent_dir_dacl() {
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let unique = format!(
            "fleet-mcp-race-{}-{:016x}",
            std::process::id(),
            rand::rng().random::<u64>()
        );
        let root = std::env::temp_dir().join(unique);
        std::fs::create_dir(&root).unwrap();
        let _cleanup = TempDirGuard(root.clone());

        let raced_dir = root.join("raced-sub");
        let token_path = raced_dir.join("t.token");
        let raced_for_hook = raced_dir.clone();
        let published = write_token_with_hooks(
            &token_path,
            "race-token",
            move || {
                std::fs::create_dir(&raced_for_hook).unwrap();
            },
            |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()
            },
        )
        .unwrap();

        let dir_handle = fleet_core::win_fs::open_dir_walk_no_follow(&raced_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&dir_handle, true).is_err(),
            "concurrently created directory DACL must not be rewritten"
        );
        drop(dir_handle);
        remove_published_token_file(&published.path, published.id).unwrap();
        assert!(!token_path.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_dot_and_space_token_leaf_are_rejected_without_touching_existing() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("tok");
        std::fs::write(&existing, "keep-me").unwrap();

        for suffix in [".", " ", ". "] {
            let mut raw = existing.clone().into_os_string();
            raw.push(suffix);
            let candidate = std::path::PathBuf::from(raw);
            let err = publish_token(&candidate, "overwrite-attempt").unwrap_err();
            let io_err = err
                .downcast_ref::<std::io::Error>()
                .expect("expected io::Error cause");
            assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
            assert_eq!(std::fs::read_to_string(&existing).unwrap(), "keep-me");
        }
    }
}
