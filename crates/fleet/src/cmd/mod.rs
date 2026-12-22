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

pub(crate) async fn run(cli: Cli) -> Result<ExitCode> {
    let ctx = Ctx::new(&cli);
    match cli.command {
        Command::Status => daemon::status(&ctx, true).await,
        Command::Bg { session, get, argv } => {
            use fleet_protocol::request::BackgroundAction;

            let session = crate::resolve::parse_id(&session, "session")?;
            let action = match get {
                Some(id) => BackgroundAction::Get { id },
                None => BackgroundAction::Start { argv },
            };
            let job = ctx.client().await?.background_job(session, action).await?;
            if ctx.json {
                crate::out::json(&job)?;
            } else {
                crate::out::line(&format!("{} {:?}", job.id, job.status))?;
                for (name, tail, cut) in [
                    ("stdout", job.stdout, job.stdout_cut),
                    ("stderr", job.stderr, job.stderr_cut),
                ] {
                    if cut || !tail.is_empty() {
                        let suffix = if cut { " (truncated)" } else { "" };
                        crate::out::line(&format!("{name}{suffix}: {tail:?}"))?;
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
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
