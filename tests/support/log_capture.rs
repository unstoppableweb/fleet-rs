use std::sync::OnceLock;

use tracing::{Dispatch, subscriber::NoSubscriber};

/// Call this before a test captures the log with a subscriber of its thread.
///
/// While one subscriber lives, `tracing` asks only the thread that reaches a
/// line first. If that thread has no subscriber, the line is off for the whole
/// process. With more, it asks all of them. The start of a capture asks again
/// for each known line, so a line that was off before is on again.
pub fn keep_log_lines() {
    // Two, not one: `tracing` then asks all before the capture starts. With one,
    // only the capture itself changes the mode, and a thread that is storing its
    // own answer at that moment could turn the line off after the capture asked.
    static OTHERS: OnceLock<[Dispatch; 2]> = OnceLock::new();
    OTHERS.get_or_init(|| [(); 2].map(|()| Dispatch::new(NoSubscriber::new())));
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use tracing::subscriber::set_default;
    use tracing::{Event, Id, Metadata, Subscriber, span};

    /// Counts the log lines of one thread.
    #[derive(Clone, Default)]
    struct Lines(Arc<AtomicUsize>);

    impl Subscriber for Lines {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, _: &Event<'_>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    fn early() {
        tracing::info!("another thread reaches it before the first call");
    }

    fn late() {
        tracing::info!("another thread reaches it during the capture");
    }

    /// The only test here with a subscriber: the first half needs a process in
    /// which nothing called `keep_log_lines`.
    #[test]
    fn a_capture_has_the_lines_that_another_thread_reaches_first() {
        let lines = Lines::default();
        let count = || lines.0.load(Ordering::Relaxed);

        let capture = set_default(lines.clone());
        thread::spawn(early).join().unwrap();
        early();
        assert_eq!(count(), 0, "`tracing` asks all: remove `keep_log_lines`");
        drop(capture);

        super::keep_log_lines();
        let _capture = set_default(lines.clone());
        early();
        assert_eq!(count(), 1, "a line that was off before the first call");
        thread::spawn(late).join().unwrap();
        late();
        assert_eq!(count(), 2, "a line that another thread reached first");
    }
}
