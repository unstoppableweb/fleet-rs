//! Command implementations.

#[cfg(any(unix, windows))]
mod bench;
#[cfg(not(any(unix, windows)))]
mod bench {
    use std::process::ExitCode;

    use anyhow::Result;

    use crate::cli::BenchArgs;
    use crate::ctx::Ctx;

    #[expect(
        clippy::unused_async,
        reason = "matches the async signature on unsupported platforms"
    )]
    pub(crate) async fn run(_ctx: &Ctx, _args: BenchArgs) -> Result<ExitCode> {
        anyhow::bail!("fleet bench is not implemented on this platform")
    }
}
mod canopy;
mod daemon;
mod endpoint;
mod group;
mod harnesses;
mod import;
mod interrupted;
mod limits;
mod mcp;
mod mcp_server;
mod pin;
mod plugin;
mod project;
mod proxy;
mod remote;
mod run;
pub(crate) use run::extension_note;
mod scheduled;
mod session;
mod settings;
mod sign_in;
mod tabs;
mod watch;
mod worktree;

use std::process::ExitCode;

use anyhow::Result;

use crate::cli::{Cli, Command, ServeCommand};
use crate::ctx::Ctx;

#[cfg(windows)]
pub(crate) fn check_cli_path(path: &std::path::Path) -> std::io::Result<()> {
    fleet_core::check_local_path(path, false, false)
}

pub(crate) fn cli_abs(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    #[cfg(windows)]
    check_cli_path(path)?;
    std::path::absolute(path)
}

pub(crate) async fn run(cli: Cli) -> Result<ExitCode> {
    let ctx = Ctx::new(&cli);
    match cli.command {
        Command::Status => daemon::status(&ctx, true).await,
        Command::Bg {
            session,
            get,
            list,
            argv,
        } => {
            use fleet_protocol::request::BackgroundAction;

            let session = crate::resolve::parse_id(&session, "session")?;
            if list {
                let jobs = ctx.client().await?.background_jobs(session).await?;
                if ctx.json {
                    crate::out::json(&jobs)?;
                } else {
                    for job in jobs {
                        crate::out::line(&format!("{} {}", job.id, job.status))?;
                    }
                }
                return Ok(ExitCode::SUCCESS);
            }
            let action = match get {
                Some(id) => BackgroundAction::Get { id },
                None => BackgroundAction::Start { argv },
            };
            let job = ctx.client().await?.background_job(session, action).await?;
            run::print_job(&ctx, job)
        }
        Command::Daemon { command } => daemon::run(&ctx, command).await,
        Command::Project { command } => project::run(&ctx, command).await,
        Command::Worktree { command } => worktree::run(&ctx, command).await,
        Command::Group { command } => group::run(&ctx, command).await,
        Command::Session { command } => session::run(&ctx, command).await,
        Command::Run { command } => run::tool(&ctx, command).await,
        Command::Tabs {
            worktree,
            closed,
            command,
        } => tabs::run(&ctx, worktree, closed, command).await,
        Command::Pin { targets, command } => match command {
            Some(crate::cli::PinCommand::List) => pin::list(&ctx).await,
            None => pin::pin(&ctx, &targets).await,
        },
        Command::Unpin { targets } => pin::unpin(&ctx, &targets).await,
        Command::Endpoint { command } => endpoint::run(&ctx, command).await,
        Command::Proxy { command } => proxy::run(&ctx, command).await,
        Command::McpServer { command } => mcp_server::run(&ctx, command).await,
        Command::Canopy { command } => canopy::run(&ctx, command).await,
        Command::Remote { command } => {
            remote::run(&ctx, command.unwrap_or(crate::cli::RemoteCommand::Status)).await
        }
        Command::Plugins => plugin::run(&ctx, crate::cli::PluginCommand::List).await,
        Command::Plugin { command } => plugin::run(&ctx, command).await,
        Command::Import { command } => import::run(&ctx, command).await,
        Command::Scheduled { command } => scheduled::run(&ctx, command).await,
        Command::Watch(args) => watch::run(&ctx, args).await,
        Command::Harnesses { command } => harnesses::run(&ctx, command).await,
        Command::Serve { command } => match command {
            ServeCommand::Mcp(args) => mcp::run(&ctx, args).await,
        },
        Command::Bench(args) => bench::run(&ctx, args).await,
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    #[test]
    fn cli_path_checks_windows_and_keeps_non_windows() {
        #[cfg(windows)]
        for raw in [r"\\s\sh", "https://tok@h/r", r"C:\w\r.", r"C:\w\r "] {
            let e = super::cli_abs(Path::new(raw)).unwrap_err().to_string();
            assert!(["tok", r"\s\", r"\r"].iter().all(|s| !e.contains(s)), "{e}");
        }
        #[cfg(not(windows))]
        assert_eq!(
            super::cli_abs("/tmp/a@b:1.".as_ref()).unwrap(),
            Path::new("/tmp/a@b:1.")
        );
    }
}
