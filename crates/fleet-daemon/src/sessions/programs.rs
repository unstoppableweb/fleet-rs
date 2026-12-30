//! Warns an agent when one of its commands has very many programs (macOS). It
//! signals nothing. A command gets each of the two warnings at most one time,
//! and again only after a look that finds it below [`FORGET_BELOW`] programs.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::{Provenance, TurnInput};
use fleet_proc::commands::{LargeCommand, available_memory_percent, large_commands};

use super::SessionManager;

const LOOK_EVERY: Duration = Duration::from_secs(10);
const MANY: usize = 200;
/// Above what usual commands have: a full computer alone warns nobody.
const URGENT_FROM: usize = 50;
const LOW_MEMORY_PERCENT: u32 = 15;
const FORGET_BELOW: usize = 25;

/// The large commands with their session, and the available memory.
type Look = fleet_proc::Result<(Vec<(Option<SessionId>, LargeCommand)>, Option<u32>)>;

#[derive(Default)]
struct Memory {
    /// The commands that got a warning, and whether it was the urgent one.
    told: HashMap<(u32, fleet_proc::StartTime), bool>,
    /// The last look failed: the log has its line until a look succeeds.
    failed: bool,
}

/// `None` for no warning, else whether it is urgent.
fn urgency(programs: usize, available: Option<u32>) -> Option<bool> {
    let low = available.is_some_and(|percent| percent < LOW_MEMORY_PERCENT);
    let urgent = low && programs >= URGENT_FROM;
    (urgent || programs >= MANY).then_some(urgent)
}

/// The session of each harness process. `None` for a process with more than
/// one: nothing says whose command it is.
fn owners(bound: impl Iterator<Item = (u32, SessionId)>) -> HashMap<u32, Option<SessionId>> {
    let mut owners = HashMap::new();
    for (pid, session) in bound {
        let owner = owners.entry(pid).or_insert(Some(session));
        *owner = owner.filter(|id| *id == session);
    }
    owners
}

impl SessionManager {
    pub(crate) fn start_program_watch(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.env.deps.shutdown.clone();
        let watch = async move {
            let mut memory = Memory::default();
            while let Some(sessions) = weak.upgrade() {
                sessions.look_at_programs(&mut memory).await;
                drop(sessions);
                tokio::time::sleep(LOOK_EVERY).await;
            }
        };
        if cfg!(target_os = "macos") {
            tokio::spawn(shutdown.run_until_cancelled_owned(watch));
        }
    }

    async fn look_at_programs(&self, memory: &mut Memory) {
        let live = self.env.index.live_snapshot().into_iter();
        let owners = owners(live.flat_map(|live| {
            let (id, processes) = (live.id, live.harness_identities().identities);
            processes.into_iter().map(move |process| (process.pid, id))
        }));
        if owners.is_empty() {
            return memory.told.clear();
        }
        let look = tokio::task::spawn_blocking(move || {
            let parents: Vec<u32> = owners.keys().copied().collect();
            let found = large_commands(&parents, FORGET_BELOW)?.into_iter();
            let found = found.map(|command| (owners[&command.parent], command));
            Look::Ok((found.collect(), available_memory_percent()))
        });
        let look = look.await.unwrap_or_else(|error| {
            let (context, source) = ("counting programs", error.into());
            Err(fleet_proc::ProcError::Io { context, source })
        });
        self.warn_of_programs(memory, look).await;
    }

    async fn warn_of_programs(&self, Memory { told, failed }: &mut Memory, look: Look) {
        let failed_before = std::mem::replace(failed, look.is_err());
        let (found, available) = match look {
            Ok(look) => look,
            Err(_) if failed_before => return,
            Err(error) => return tracing::warn!(%error, "cannot count the programs of commands"),
        };
        told.retain(|leader, _| found.iter().any(|(_, command)| command.leader == *leader));
        let sends = found.into_iter().filter_map(|(owner, command)| {
            let (leader, programs, name) = (command.leader, command.programs, command.name);
            // Without an owner only the log gets a line, from the plain number.
            let available = available.filter(|_| owner.is_some());
            let urgent = urgency(programs, available)?;
            if told.get(&leader) >= Some(&urgent) {
                return None;
            }
            let mut text = format!(
                "One of your commands has {programs} programs now, most often `{name}`. \
                 Stop this command now if you did not expect it."
            );
            if let Some(percent) = available.filter(|_| urgent) {
                let _ = write!(text, "\nURGENT: {percent} % of the memory is available.");
            }
            Some(async move {
                let Some(session) = owner else {
                    tracing::warn!(%programs, "very many programs below a shared harness process");
                    return Some((leader, urgent));
                };
                let input = TurnInput::text(text);
                let steer = self.steer_guarded(session, input, Provenance::System, None);
                // Not sent, for example because no turn runs: the next look tries again.
                (!steer.await.is_err_and(|error| error.not_sent)).then_some((leader, urgent))
            })
        });
        let sent = futures::future::join_all(sends).await;
        told.extend(sent.into_iter().flatten());
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::{PermissionMode, SessionState};
    use fleet_protocol::page::PageRequest;

    use super::super::authority_tests::Rig;
    use super::*;
    use crate::ctx::RequestCtx;

    #[test]
    fn the_numbers_and_the_owner_of_a_process() {
        for (programs, available, expected) in [
            (199, Some(15), None),
            (200, Some(15), Some(false)),
            (200, None, Some(false)),
            (49, Some(0), None),
            (50, Some(14), Some(true)),
        ] {
            assert_eq!(urgency(programs, available), expected, "{programs}");
        }
        let (one, two) = (SessionId::new(), SessionId::new());
        let owners = owners([(1, one), (2, one), (2, two)].into_iter());
        assert_eq!((owners[&1], owners[&2]), (Some(one), None));
    }

    /// One look: the programs of one command (0: none is large), the memory.
    #[allow(clippy::unnecessary_wraps, reason = "a look can fail")]
    fn look(owner: Option<SessionId>, (programs, memory): (usize, u32)) -> Look {
        let (parent, leader, name) = (1, (42, 7), "node".to_owned());
        #[rustfmt::skip]
        let command = LargeCommand { parent, leader, programs, name };
        let found = (programs > 0).then_some((owner, command));
        Ok((Vec::from_iter(found), Some(memory)))
    }

    /// Runs a turn that ends at its first steer. Gives every steer it got.
    async fn steers(rig: &Rig, id: SessionId, memory: &mut Memory, looks: Vec<Look>) -> String {
        let sessions = &rig.kernel.sessions;
        let ctx = RequestCtx::internal();
        let turn = sessions.send_turn(&ctx, id, TurnInput::text("!wait"));
        let turn = turn.await.unwrap();
        for look in looks {
            Box::pin(sessions.warn_of_programs(memory, look)).await;
        }
        loop {
            let idle = sessions.get(id).await.unwrap().state == SessionState::Idle;
            let page = sessions.transcript(id, PageRequest::first(100)).await;
            let mut items = page.unwrap().items;
            items.retain(|item| item.turn == Some(turn));
            let text = format!("{items:?}");
            if idle && text.contains("[steered ->") {
                return text;
            }
            tokio::task::yield_now().await;
        }
    }

    /// A right run with many programs is told one time over several looks. A
    /// second plain steer would end its turn before the urgent one.
    #[tokio::test]
    async fn each_warning_reaches_a_running_turn_one_time() {
        let (rig, mut memory) = (Rig::new().await, Memory::default());
        let id = rig.session("fake:steer=1", PermissionMode::Ask).await.id;
        // No turn runs: nothing is sent, and it does not count as told.
        let sessions = &rig.kernel.sessions;
        let idle = sessions.warn_of_programs(&mut memory, look(Some(id), (240, 90)));
        Box::pin(idle).await;
        assert_eq!(memory.told.len(), 0);
        for (looks, sent, not_sent) in [
            (&[(241, 90)][..], "has 241 programs", "URGENT"),
            (&[(300, 90), (729, 90), (60, 9)], "URGENT: 9 %", "has 7"),
            // Nothing after the urgent one, until the number fell.
            (&[(270, 9), (0, 9), (230, 90)], "has 230 ", "has 270 "),
        ] {
            let looks = looks.iter().map(|one| look(Some(id), *one)).collect();
            let steers = steers(&rig, id, &mut memory, looks);
            let text = tokio::time::timeout(Duration::from_secs(30), steers).await;
            let text = text.expect("the turn gets a steer");
            assert!(text.contains(sent) && !text.contains(not_sent), "{text}");
        }
        rig.stop().await;
    }

    /// 100 failed looks give one log line. Later looks work, with one line, too.
    #[tokio::test]
    async fn failed_looks_and_a_shared_process_give_one_log_line() {
        let (rig, mut memory) = (Rig::new().await, Memory::default());
        let logs = crate::secrets::log_capture::logs();
        let failed = |_| Err(fleet_proc::ProcError::Unsupported("failed-look"));
        let shared = [(0, 90), (8231, 9), (8231, 9)].map(|one| look(None, one));
        for look in (0..100).map(failed).chain(shared) {
            Box::pin(rig.kernel.sessions.warn_of_programs(&mut memory, look)).await;
        }
        let count = |text: &str| logs.text().matches(text).count();
        assert_eq!((count("failed-look"), count("programs=8231")), (1, 1));
        rig.stop().await;
    }
}
