//! Test-only pause points, keyed by session: a test arms one for a session,
//! the code under test waits there for that session only, and the test
//! releases it once it has made the interleaving it needs. Compiled for the
//! crate's own tests only.

use std::collections::HashMap;

use fleet_core::SessionId;
use parking_lot::Mutex;
use tokio::sync::oneshot;

/// An armed pause: tells the test it was reached, then waits for release.
type Armed<T> = (oneshot::Sender<T>, oneshot::Receiver<()>);

/// One pause point (see the module docs). It can also be armed for any
/// session, for a pass whose session the test cannot know in advance (a
/// create's).
#[derive(Debug, Default)]
pub(crate) struct Gate<T = ()>(Mutex<HashMap<Option<SessionId>, Armed<T>>>);

impl Gate {
    #[cfg(feature = "test-support")]
    pub(crate) async fn pause_bounded(&self, session: SessionId) {
        tokio::time::timeout(std::time::Duration::from_secs(30), self.pause(session))
            .await
            .expect("test gate release timed out");
    }

    /// Waits here if the gate is armed for `session`, or for any session
    /// (once).
    pub(crate) async fn pause(&self, session: SessionId) {
        self.pause_with(session, ()).await;
    }

    pub(crate) fn pause_writer(&self, session: SessionId) {
        if let Some((reached, mut release)) = self.take(session) {
            let _ = reached.send(());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
            while matches!(release.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the writer gate has a release"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }

    pub(crate) fn signal(&self, session: SessionId) {
        if let Some((reached, _)) = self.take(session) {
            let _ = reached.send(());
        }
    }
}

impl<T> Gate<T> {
    pub(crate) async fn pause_with(&self, session: SessionId, value: T) {
        if let Some((reached, release)) = self.take(session) {
            let _ = reached.send(value);
            let _ = release.await;
        }
    }

    fn take(&self, session: SessionId) -> Option<Armed<T>> {
        let mut armed = self.0.lock();
        armed.remove(&Some(session)).or_else(|| armed.remove(&None))
    }

    /// Arms the gate for `session`'s next pass: `(reached, release)`.
    pub(crate) fn arm(&self, session: SessionId) -> (oneshot::Receiver<T>, oneshot::Sender<()>) {
        self.arm_key(Some(session))
    }

    /// Arms the gate for the next pass of any session.
    pub(crate) fn arm_any(&self) -> (oneshot::Receiver<T>, oneshot::Sender<()>) {
        self.arm_key(None)
    }

    fn arm_key(&self, key: Option<SessionId>) -> (oneshot::Receiver<T>, oneshot::Sender<()>) {
        let (reached_tx, reached) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        self.0.lock().insert(key, (reached_tx, release_rx));
        (reached, release)
    }
}

/// A one-shot failure, keyed by session: a test arms it, and the code under
/// test fails the next pass for that session only (or, armed for any
/// session, the next pass of any session).
#[derive(Default)]
pub(crate) struct FailOnce(Mutex<std::collections::HashSet<Option<SessionId>>>);

impl FailOnce {
    /// Fails the next pass for `session`.
    pub(crate) fn arm(&self, session: SessionId) {
        self.0.lock().insert(Some(session));
    }

    /// Fails the next pass of any session.
    pub(crate) fn arm_any(&self) {
        self.0.lock().insert(None);
    }

    /// Whether this pass for `session` fails (once).
    pub(crate) fn take(&self, session: SessionId) -> bool {
        let mut armed = self.0.lock();
        armed.remove(&Some(session)) || armed.remove(&None)
    }
}

/// A lasting switch, keyed by session: on for that session from `arm` on.
#[derive(Default)]
pub(crate) struct Switch(Mutex<std::collections::HashSet<SessionId>>);

impl Switch {
    /// Turns the switch on for `session`.
    pub(crate) fn arm(&self, session: SessionId) {
        self.0.lock().insert(session);
    }

    /// Whether the switch is on for `session`.
    pub(crate) fn is_on(&self, session: SessionId) -> bool {
        self.0.lock().contains(&session)
    }
}
