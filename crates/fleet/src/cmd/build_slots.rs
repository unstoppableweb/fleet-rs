//! `fleet build-slots`: which agent builds hold the machine-wide build slots
//! and which wait (read from the slot files directly; no daemon needed).

use std::process::ExitCode;

use anyhow::Result;
use fleet_core::Timestamp;
use fleet_proc::build_slots::{self, Entry, Usage};

use crate::ctx::Ctx;
use crate::out::{Table, elapsed, json};

pub(crate) fn run(ctx: &Ctx) -> Result<ExitCode> {
    let dir = ctx.paths.home.join(build_slots::DIR).join("slots");
    let usage = match build_slots::usage(&dir) {
        Ok(usage) => usage,
        // No daemon has set the guard up (or it is off).
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Usage::default(),
        Err(e) => return Err(e.into()),
    };
    if ctx.json {
        json(&usage)?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut table = Table::new(&["SLOT", "PID", "COMMAND", "FOR", "DIRECTORY"]);
    let mut row = |slot: String, entry: Option<&Entry>| {
        let cells = entry.map_or_else(
            || vec![String::new(); 4],
            |e| {
                let since = Timestamp(i64::try_from(e.since).unwrap_or(0).saturating_mul(1000));
                vec![
                    e.pid.to_string(),
                    e.command.clone(),
                    elapsed(since),
                    e.cwd.clone(),
                ]
            },
        );
        table.row([vec![slot], cells].concat());
    };
    for held in &usage.held {
        row(held.slot.to_string(), held.entry.as_ref());
    }
    for waiter in &usage.waiting {
        row("waiting".to_owned(), Some(waiter));
    }
    crate::out::line(&format!(
        "{} of {} build slots in use, {} waiting",
        usage.held.len(),
        usage.slots,
        usage.waiting.len()
    ))?;
    if !(usage.held.is_empty() && usage.waiting.is_empty()) {
        table.print("")?;
    }
    Ok(ExitCode::SUCCESS)
}
