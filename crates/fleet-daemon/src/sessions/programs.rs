//! Warns a Claude agent when one of its commands has very many programs (macOS).
//! It signals nothing. A command gets each of the two warnings at most one time,
//! as long as its Unix session has a program.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::{Provenance, TurnInput};
use fleet_proc::commands::{AgentCommand, Commands, Harnesses, available_memory_percent, look};

use super::SessionManager;

const LOOK_EVERY: Duration = Duration::from_secs(10);
/// So that one slow session does not hold the next look for the others.
const SEND_LIMIT: Duration = Duration::from_secs(5);
const MANY: usize = 200;
/// Above what usual commands have: a full computer alone warns nobody.
const URGENT_FROM: usize = 50;
const LOW_MEMORY_PERCENT: u32 = 15;

/// What the watch knows of a command.
#[derive(Clone, Default)]
struct Note {
    /// `None` if the harness process can serve more than one session.
    agent: Option<SessionId>,
    /// The agent got a warning, and whether it was the urgent one.
    told: Option<bool>,
    /// The log has the line that no agent got a warning.
    logged: bool,
    /// The looks that found it large with little memory. The parent hears at the second.
    grave: usize,
}

#[derive(Default)]
struct Watch {
    commands: Commands<Note>,
    /// The last look failed: the log has its line until a look succeeds.
    failed: bool,
}

/// `None` for no warning, else whether it is urgent.
fn urgency(programs: usize, available: Option<u32>) -> Option<bool> {
    let low = available.is_some_and(|percent| percent < LOW_MEMORY_PERCENT);
    let urgent = low && programs >= URGENT_FROM;
    (urgent || programs >= MANY).then_some(urgent)
}

impl SessionManager {
    pub(crate) fn start_program_watch(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.env.deps.shutdown.clone();
        let watch = async move {
            let mut watch = Watch::default();
            while let Some(sessions) = weak.upgrade() {
                sessions.look_at_programs(&mut watch).await;
                drop(sessions);
                tokio::time::sleep(LOOK_EVERY).await;
            }
        };
        if cfg!(target_os = "macos") {
            tokio::spawn(shutdown.run_until_cancelled_owned(watch));
        }
    }

    async fn look_at_programs(&self, watch: &mut Watch) {
        let mut harnesses = Harnesses::new();
        for live in self.env.index.live_snapshot() {
            let (processes, agent) = live.agent().unwrap_or_default();
            for process in processes {
                let note = Note {
                    agent,
                    ..Note::default()
                };
                harnesses.insert(process.pid, (process.start_time, note));
            }
        }
        if harnesses.is_empty() && watch.commands.is_empty() {
            return;
        }
        let mut commands = std::mem::take(&mut watch.commands);
        let looked = tokio::task::spawn_blocking(move || {
            let looked = look(&harnesses, &mut commands, URGENT_FROM);
            (looked.map(|()| available_memory_percent()), commands)
        });
        let looked = looked.await.unwrap_or_else(|error| {
            let (context, source) = ("counting programs", error.into());
            (
                Err(fleet_proc::ProcError::Io { context, source }),
                Commands::new(),
            )
        });
        watch.commands = looked.1;
        self.warn_of_programs(watch, looked.0).await;
    }

    /// Takes the result of a look: the available memory, if it can be read.
    async fn warn_of_programs(&self, watch: &mut Watch, looked: fleet_proc::Result<Option<u32>>) {
        let failed_before = std::mem::replace(&mut watch.failed, looked.is_err());
        let available = match looked {
            Ok(available) => available,
            Err(_) if failed_before => return,
            Err(error) => return tracing::warn!(%error, "cannot count the programs of commands"),
        };
        let commands = watch.commands.values_mut();
        futures::future::join_all(commands.map(|command| self.warn_of(command, available))).await;
    }

    fn tell_parent(&self, agent: SessionId, programs: usize, name: &str) {
        let row = self.env.index.live(agent).map(|live| live.shown_row());
        let parent = row.as_ref().and_then(|row| row.parent);
        if let (Some(row), Some(parent), Some(hooks)) = (row, parent, self.env.hooks()) {
            let text = format!(
                "A command of delegate {} ({agent}) had {programs} programs, most often `{name}`, \
                 with little memory left. Fleet stopped nothing. If you do not expect it, call \
                 fleet_delegate_message about it, or fleet_delegate_stop to stop the delegate.",
                row.title
            );
            hooks.told_of_delegate(parent, text);
        }
    }

    async fn warn_of(&self, command: &mut AgentCommand<Note>, available: Option<u32>) {
        let (programs, name, note) = (command.programs, &command.name, &mut command.note);
        // Without an agent only the log gets a line, from the plain number.
        let available = available.filter(|_| note.agent.is_some());
        let Some(urgent) = urgency(programs, available) else {
            return;
        };
        if urgent && programs >= MANY {
            note.grave += 1;
            if let (Some(agent), 2) = (note.agent, note.grave) {
                self.tell_parent(agent, programs, name);
            }
        }
        if note.told >= Some(urgent) {
            return;
        }
        let mut sent = false;
        if let Some(agent) = note.agent {
            let mut text = format!(
                "One of your commands has {programs} programs now, most often `{name}`. \
                 Stop this command now if you did not expect it."
            );
            if let Some(percent) = available.filter(|_| urgent) {
                let _ = write!(text, "\nURGENT: {percent} % of the memory is available.");
            }
            let steer = self.steer_guarded(agent, TurnInput::text(text), Provenance::System, None);
            let steer = tokio::time::timeout(SEND_LIMIT, steer).await;
            // Without an answer it counts as sent: it can still arrive.
            sent = !matches!(&steer, Ok(Err(error)) if error.not_sent);
            if sent && !matches!(steer, Ok(Ok(()))) {
                tracing::warn!(session = %agent, %programs, ?steer, "a warning may be lost");
            }
        }
        if sent {
            note.told = Some(urgent);
        } else if !std::mem::replace(&mut note.logged, true) {
            // No turn runs, or no agent is known. A later look tries again.
            tracing::warn!(session = ?note.agent, %programs, name, "very many programs, no agent told");
        }
    }
}

#[cfg(test)]
impl SessionManager {
    /// Looks that find one command of `agent`: the programs, and the memory. Gives
    /// the number of lines after each look.
    pub(crate) async fn looks_find<const N: usize>(
        &self,
        agent: SessionId,
        looks: [(usize, u32); N],
        lines: impl Fn() -> usize,
    ) -> [usize; N] {
        let (mut watch, mut found) = (Watch::default(), [0; N]);
        for ((programs, memory), found) in looks.into_iter().zip(&mut found) {
            let command = watch.commands.entry(42).or_default();
            (command.programs, command.note.agent) = (programs, Some(agent));
            Box::pin(self.warn_of_programs(&mut watch, Ok(Some(memory)))).await;
            *found = lines();
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::PermissionMode;
    use fleet_protocol::page::PageRequest;

    use super::super::authority_tests::Rig;
    use super::*;
    use crate::ctx::RequestCtx;

    #[test]
    fn the_numbers_for_a_warning() {
        let looks = [(199, Some(15)), (200, None), (49, Some(0)), (50, Some(14))];
        let found = looks.map(|(programs, available)| urgency(programs, available));
        assert_eq!(found, [None, Some(false), None, Some(true)]);
    }

    /// A look that finds one command with these programs, and this memory.
    async fn finds(rig: &Rig, watch: &mut Watch, agent: Option<SessionId>, look: (usize, u32)) {
        let command = watch.commands.entry(42).or_default();
        (command.programs, command.name) = (look.0, "node".into());
        command.note.agent = agent;
        let looked = Ok(Some(look.1));
        Box::pin(rig.kernel.sessions.warn_of_programs(watch, looked)).await;
    }

    /// Also after the number fell. Each turn takes only its first steer.
    #[tokio::test]
    async fn each_warning_reaches_a_running_turn_one_time() {
        let (rig, mut watch) = (Rig::new().await, Watch::default());
        let id = rig.session("fake:steer=1", PermissionMode::Ask).await.id;
        let (sessions, ctx) = (&rig.kernel.sessions, RequestCtx::internal());
        for looks in [
            &[(241, 90)][..],
            &[(300, 90), (9, 90), (729, 90), (60, 9)],
            &[(270, 9), (9, 9), (230, 90), (0, 0)],
        ] {
            let turn = sessions.send_turn(&ctx, id, TurnInput::text("!wait"));
            let turn = turn.await.unwrap();
            for look in looks {
                finds(&rig, &mut watch, Some(id), *look).await;
            }
            if looks.contains(&(0, 0)) {
                sessions.steer(id, TurnInput::text("done!")).await.unwrap();
            }
            let last = async || sessions.get(id).await.unwrap().last_turn;
            let end = async {
                while last().await.is_none_or(|last| last.turn != turn) {
                    tokio::task::yield_now().await;
                }
            };
            let end = tokio::time::timeout(Duration::from_secs(30), end).await;
            end.expect("a steer ends the turn");
        }
        let page = sessions.transcript(id, PageRequest::first(100)).await;
        let text = format!("{:?}", page.unwrap().items);
        let sent = |part: &str| text.contains(part);
        assert!(sent("has 241 programs now, most often `node`"), "{text}");
        assert!(sent("has 60 programs") && sent("URGENT: 9 %"), "{text}");
        let more = ["has 3", "has 7", "has 27", "has 23"].into_iter().any(sent);
        assert!(sent("done!") && !more, "{text}");
        rig.kernel.shutdown().await;
    }

    /// One for 100 failed looks, a pooled process, and an agent without a turn.
    #[tokio::test]
    async fn the_log_gets_one_line_when_no_agent_is_told() {
        let (rig, mut watch) = (Rig::new().await, Watch::default());
        let logs = crate::secrets::log_capture::logs();
        for _ in 0..100 {
            let failed = Err(fleet_proc::ProcError::Unsupported("failed-look"));
            Box::pin(rig.kernel.sessions.warn_of_programs(&mut watch, failed)).await;
        }
        let id = rig.session("fake:steer=1", PermissionMode::Ask).await.id;
        for (agent, memory) in [(None, 9), (Some(id), 90)] {
            let mut watch = Watch::default();
            for programs in [199, 8231, 8231] {
                finds(&rig, &mut watch, agent, (programs, memory)).await;
            }
        }
        let text = logs.text();
        // Other tests write to the same log: only these two lines have this number.
        let own = |line: &&str| line.contains("no agent told") && line.contains("programs=8231");
        let found = (
            text.matches("failed-look").count(),
            text.lines().filter(own).count(),
        );
        assert_eq!(found, (1, 2));
        rig.kernel.shutdown().await;
    }

    /// Another steer holds the session. A warning without an answer counts as told.
    #[tokio::test]
    async fn a_send_that_hangs_does_not_hold_the_next_look() {
        static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
        let (rig, mut watch) = (Rig::new().await, Watch::default());
        let id = rig.session("fake:steer=1", PermissionMode::Ask).await.id;
        let (sessions, ctx) = (&rig.kernel.sessions, RequestCtx::internal());
        let turn = sessions.send_turn(&ctx, id, TurnInput::text("!wait"));
        turn.await.unwrap();
        let guard: crate::reach::SendGuard = Arc::new(|| {
            Box::pin(async {
                drop(GATE.acquire().await);
                Ok(())
            })
        });
        let held = TurnInput::text("held");
        let held = sessions.steer_guarded(id, held, Provenance::System, Some(guard));
        let mut held = std::pin::pin!(held);
        let logs = crate::secrets::log_capture::logs();
        assert!(futures::poll!(held.as_mut()).is_pending());
        tokio::time::pause();
        let look = finds(&rig, &mut watch, Some(id), (240, 90));
        let look = tokio::time::timeout(LOOK_EVERY, look).await;
        look.expect("the look ends before the next one");
        tokio::time::resume();
        assert_eq!(watch.commands[&42].note.told, Some(false));
        let line = format!("a warning may be lost session={id} programs=240");
        assert!(logs.text().contains(&line), "the log says it");
        GATE.add_permits(9);
        rig.kernel.shutdown().await;
    }
}
