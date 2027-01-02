//! Re-reads of the lists the pages show: one at a time per list, the latest
//! answer wins.
//!
//! A page asks for its list when it opens and again on every catalog change
//! it shows, which at scale can be many times a second (sessions starting
//! and ending move the plugin manager's "used by"). Each list is therefore
//! **single-flight with one trailing re-read** (the pattern of the Codex
//! skills refresh, `fleet-harness-codex/src/skills.rs`): while a read is in
//! flight, further requests only leave the newest one waiting, and when the
//! read ends the waiting one starts, once. A list may also have a least gap
//! between two reads ([`List::min_gap`]: the usage listing scans every stored
//! selection, so it is read at most once a second). A burst of any size is
//! then at most two reads, the daemon serves no read nobody will see, and the
//! page always ends with an answer from after the burst.
//!
//! Every read is also numbered, and an answer is delivered only if no later
//! read of the list delivered already: a read made outside this schedule
//! (the reply to the GUI's own change, the re-read after a change an older
//! daemon does not announce) cannot be overtaken by an older answer, and
//! [`Reads::supersede`] drops the answers of reads that started before a
//! change the GUI applied itself.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::{Mailbox, Update};

/// A read waiting for its turn.
type Read = Pin<Box<dyn Future<Output = Option<Update>> + Send>>;

/// A list a page shows and re-reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum List {
    /// `list_plugins`.
    Plugins,
    /// `list_plugin_usage`.
    Usage,
    /// `get_project_plugins` (the one project the panel edits).
    ProjectPlugins,
    /// `list_endpoints`.
    Endpoints,
    /// `get_claude_setting_sources`.
    SettingSources,
    /// `list_harnesses`.
    Harnesses,
    /// `get_limits`.
    Limits,
    /// `list_mcp_servers`.
    McpServers,
    /// `get_on_restart`.
    OnRestart,
    /// `list_scheduled_sends` (the open ones).
    Scheduled,
    /// `get_usage_resume`.
    UsageResume,
    Approvals,
    /// `run_extension` (the panel of the open session).
    Panel,
}

impl List {
    const COUNT: usize = 13;

    const fn index(self) -> usize {
        match self {
            Self::Plugins => 0,
            Self::Usage => 1,
            Self::ProjectPlugins => 2,
            Self::Endpoints => 3,
            Self::SettingSources => 4,
            Self::Harnesses => 5,
            Self::Limits => 6,
            Self::McpServers => 7,
            Self::OnRestart => 8,
            Self::Scheduled => 9,
            Self::UsageResume => 10,
            Self::Approvals => 11,
            Self::Panel => 12,
        }
    }

    /// The least time between the starts of two reads of the list. The
    /// usage listing reads every stored selection and asks which sessions
    /// are live, and what it counts moves with every session that starts or
    /// ends, so it is read at most once a second; the others are cheap and
    /// change rarely.
    const fn min_gap(self) -> Duration {
        match self {
            Self::Usage | Self::Approvals => Duration::from_secs(1),
            // An agent can change its list many times a second.
            Self::Panel => Duration::from_millis(100),
            _ => Duration::ZERO,
        }
    }
}

#[derive(Default)]
struct Slot {
    /// The number of the latest read started (or begun outside the
    /// schedule).
    started: u64,
    /// The number of the latest read whose answer was delivered, or that
    /// [`Reads::supersede`] declared stale.
    delivered: u64,
    /// The scheduled read in flight, if any.
    running: Option<AbortHandle>,
    /// The newest read asked for while one was in flight.
    waiting: Option<Read>,
    /// When the last scheduled read started.
    last_start: Option<Instant>,
}

/// The reads of one connection. Dropping the [`ReadsOwner`] closes it.
#[derive(Default)]
pub(super) struct Reads {
    panel_turn: tokio::sync::Mutex<()>,
    slots: Mutex<[Slot; List::COUNT]>,
    closed: AtomicBool,
}

impl std::fmt::Debug for Reads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reads").finish_non_exhaustive()
    }
}

impl Reads {
    pub(super) fn panel(
        self: &Arc<Self>,
        mailbox: Arc<Mailbox>,
        press: bool,
        job: impl Future<Output = Option<Update>> + Send + 'static,
    ) {
        let reads = Arc::clone(self);
        let job = async move {
            let _turn = reads.panel_turn.lock().await;
            if reads.closed.load(Ordering::Acquire) {
                return None;
            }
            job.await
        };
        if press {
            tokio::spawn(async move {
                if let Some(answer) = job.await {
                    mailbox.push(answer);
                }
            });
        } else {
            self.spawn(List::Panel, mailbox, job);
        }
    }

    /// Asks for `read` of `list`: it starts now if no read of the list is in
    /// flight (after the list's least gap), else it waits for the one in
    /// flight and replaces whatever was waiting.
    pub(super) fn spawn<F>(self: &Arc<Self>, list: List, mailbox: Arc<Mailbox>, read: F)
    where
        F: Future<Output = Option<Update>> + Send + 'static,
    {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut slots = self.slots.lock();
        let slot = &mut slots[list.index()];
        if slot.running.is_some() {
            slot.waiting = Some(Box::pin(read));
            return;
        }
        self.start(slot, list, mailbox, Box::pin(read));
    }

    /// Starts `read` as the list's read in flight (the slot is locked).
    fn start(self: &Arc<Self>, slot: &mut Slot, list: List, mailbox: Arc<Mailbox>, read: Read) {
        let now = Instant::now();
        let at = slot
            .last_start
            .map_or(now, |last| (last + list.min_gap()).max(now));
        slot.last_start = Some(at);
        slot.started += 1;
        let number = slot.started;
        let reads = Arc::clone(self);
        let task = tokio::spawn(async move {
            tokio::time::sleep_until(at).await;
            let answer = read.await;
            if let Some(update) = answer {
                reads.deliver(list, number, &mailbox, update);
            }
            reads.finished(list, mailbox);
        });
        slot.running = Some(task.abort_handle());
    }

    /// The read in flight ended: the waiting one, if any, starts.
    fn finished(self: &Arc<Self>, list: List, mailbox: Arc<Mailbox>) {
        let mut slots = self.slots.lock();
        let slot = &mut slots[list.index()];
        slot.running = None;
        if self.closed.load(Ordering::Acquire) {
            slot.waiting = None;
            return;
        }
        if let Some(next) = slot.waiting.take() {
            self.start(slot, list, mailbox, next);
        }
    }

    /// Numbers a read made outside the schedule (the reply to the GUI's own
    /// change, or a re-read after it); deliver its answer with
    /// [`Self::deliver`].
    pub(super) fn begin(&self, list: List) -> u64 {
        let mut slots = self.slots.lock();
        let slot = &mut slots[list.index()];
        slot.started += 1;
        slot.started
    }

    /// Declares every read of `list` started so far stale: the GUI applied
    /// a change itself, and an answer read before it would undo that. A read
    /// asked for after this delivers as usual.
    pub(super) fn supersede(&self, list: List) {
        let mut slots = self.slots.lock();
        let slot = &mut slots[list.index()];
        slot.delivered = slot.started;
        if list == List::Harnesses {
            slot.waiting = None;
        }
    }

    /// Declares the reads of `list` so far stale (as [`Self::supersede`])
    /// and asks for `read`, made after a change: a read in flight may have
    /// read before the change, so its answer is dropped and `read` (which
    /// waits for it) is delivered instead. The list always ends current.
    pub(super) fn refresh<F>(self: &Arc<Self>, list: List, mailbox: Arc<Mailbox>, read: F)
    where
        F: Future<Output = Option<Update>> + Send + 'static,
    {
        self.supersede(list);
        self.spawn(list, mailbox, read);
    }

    /// Delivers the answer of read `number` of `list`, unless a later read of
    /// it delivered already or the connection is gone. Returns whether it was
    /// delivered.
    pub(super) fn deliver(
        &self,
        list: List,
        number: u64,
        mailbox: &Mailbox,
        update: Update,
    ) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let mut slots = self.slots.lock();
        let slot = &mut slots[list.index()];
        if number <= slot.delivered {
            return false;
        }
        slot.delivered = number;
        // Under the lock, so a later read cannot deliver in between.
        mailbox.push(update);
        true
    }

    /// The connection is gone: every read in flight is aborted, nothing
    /// waiting starts, and nothing more is delivered.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut slots = self.slots.lock();
        for slot in slots.iter_mut() {
            slot.waiting = None;
            if let Some(running) = slot.running.take() {
                running.abort();
            }
        }
    }
}

/// The connection's [`Reads`], closed when the connection's pump ends.
#[derive(Debug, Default)]
pub(super) struct ReadsOwner(Arc<Reads>);

impl ReadsOwner {
    /// The reads, for the commands of this connection.
    pub(super) const fn reads(&self) -> &Arc<Reads> {
        &self.0
    }
}

impl Drop for ReadsOwner {
    fn drop(&mut self) {
        self.0.close();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn named(name: &str) -> Update {
        Update::ActionFailed(name.to_owned())
    }

    fn taken(mailbox: &Mailbox) -> Vec<String> {
        let mut buf = Vec::new();
        mailbox.take(&mut buf);
        buf.into_iter()
            .filter_map(|u| match u {
                Update::ActionFailed(name) => Some(name),
                _ => None,
            })
            .collect()
    }

    /// A read that takes `took`, counts itself and answers `name`.
    fn read(
        calls: &Arc<AtomicUsize>,
        took: Duration,
        name: String,
    ) -> impl Future<Output = Option<Update>> + Send + 'static {
        let calls = Arc::clone(calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(took).await;
            Some(named(&name))
        }
    }

    #[test]
    fn an_older_answer_after_a_newer_one_is_dropped() {
        let reads = Reads::default();
        let mailbox = Mailbox::new(16);
        let old = reads.begin(List::Plugins);
        let new = reads.begin(List::Plugins);
        assert!(reads.deliver(List::Plugins, new, &mailbox, named("new")));
        assert!(!reads.deliver(List::Plugins, old, &mailbox, named("old")));
        assert_eq!(taken(&mailbox), ["new"]);
        // Another list has its own numbers.
        let other = reads.begin(List::Endpoints);
        assert!(reads.deliver(List::Endpoints, other, &mailbox, named("eps")));
    }

    #[test]
    fn a_change_applied_locally_drops_the_reads_started_before_it() {
        let reads = Reads::default();
        let mailbox = Mailbox::new(16);
        let before = reads.begin(List::Plugins);
        reads.supersede(List::Plugins);
        assert!(!reads.deliver(List::Plugins, before, &mailbox, named("before")));
        let after = reads.begin(List::Plugins);
        assert!(reads.deliver(List::Plugins, after, &mailbox, named("after")));
        assert_eq!(taken(&mailbox), ["after"]);
    }

    #[tokio::test(start_paused = true)]
    async fn panel_press_waiting_at_disconnect_never_runs() {
        let reads = Arc::new(Reads::default());
        let calls = Arc::new(AtomicUsize::new(0));
        reads.panel(Mailbox::new(16), false, std::future::pending());
        tokio::time::sleep(Duration::from_millis(5)).await;
        let job = read(&calls, Duration::ZERO, "press".into());
        reads.panel(Mailbox::new(16), true, job);
        // The press waits for the turn of the read.
        tokio::time::sleep(Duration::from_millis(5)).await;
        reads.close();
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn panel_press_and_read_take_turns_in_either_order() {
        for press_first in [true, false] {
            let reads = Arc::new(Reads::default());
            let mailbox = Mailbox::new(16);
            let calls = Arc::new(AtomicUsize::new(0));
            let slow = read(&calls, Duration::from_millis(50), "first".into());
            reads.panel(mailbox.clone(), press_first, slow);
            tokio::time::sleep(Duration::from_millis(5)).await;
            let fast = read(&calls, Duration::ZERO, "second".into());
            reads.panel(mailbox.clone(), !press_first, fast);
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(taken(&mailbox), ["first", "second"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_while_a_read_is_in_flight_ends_with_a_read_after_it() {
        let reads = Arc::new(Reads::default());
        let mailbox = Mailbox::new(16);
        let calls = Arc::new(AtomicUsize::new(0));
        // The catalog event's read starts before the change is committed...
        let before = read(&calls, Duration::from_millis(50), "without".to_owned());
        reads.spawn(List::McpServers, Arc::clone(&mailbox), before);
        tokio::task::yield_now().await;
        // ...and the change's answer arrives while it is in flight.
        let after = read(&calls, Duration::ZERO, "with the server".to_owned());
        reads.refresh(List::McpServers, Arc::clone(&mailbox), after);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(taken(&mailbox), ["with the server"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_is_one_read_and_one_trailing_read_with_the_newest_answer() {
        let reads = Arc::new(Reads::default());
        let mailbox = Mailbox::new(64);
        let calls = Arc::new(AtomicUsize::new(0));
        // A slow read (three frames long), then a thousand more asked for
        // while it runs.
        for n in 0..1_000 {
            let request = read(&calls, Duration::from_millis(50), format!("read {n}"));
            reads.spawn(List::Plugins, Arc::clone(&mailbox), request);
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one read, one trailing");
        assert_eq!(taken(&mailbox), ["read 0", "read 999"]);
    }

    #[tokio::test(start_paused = true)]
    async fn usage_is_read_at_most_once_a_second_and_ends_current() {
        let reads = Arc::new(Reads::default());
        let mailbox = Mailbox::new(64);
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        // Sessions starting and ending for ten seconds: a request per frame.
        let mut n = 0;
        while started.elapsed() < Duration::from_secs(10) {
            let request = read(&calls, Duration::from_millis(5), format!("usage {n}"));
            reads.spawn(List::Usage, Arc::clone(&mailbox), request);
            tokio::time::sleep(Duration::from_millis(16)).await;
            n += 1;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let calls = calls.load(Ordering::SeqCst);
        assert!((10..=12).contains(&calls), "{calls} reads for {n} requests");
        let answers = taken(&mailbox);
        assert_eq!(answers.last(), Some(&format!("usage {}", n - 1)));
    }

    #[tokio::test(start_paused = true)]
    async fn closing_aborts_what_is_in_flight_and_drops_what_waits() {
        let owner = ReadsOwner::default();
        let reads = Arc::clone(owner.reads());
        let mailbox = Mailbox::new(16);
        let calls = Arc::new(AtomicUsize::new(0));
        let slow = read(&calls, Duration::from_secs(5), "slow".to_owned());
        reads.spawn(List::Harnesses, Arc::clone(&mailbox), slow);
        let next = read(&calls, Duration::ZERO, "next".to_owned());
        reads.spawn(List::Harnesses, Arc::clone(&mailbox), next);
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(owner);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the waiting read never ran"
        );
        assert_eq!(taken(&mailbox), Vec::<String>::new());
        // A closed connection's reads deliver nothing.
        let late = reads.begin(List::Harnesses);
        assert!(!reads.deliver(List::Harnesses, late, &mailbox, named("late")));
    }
}
