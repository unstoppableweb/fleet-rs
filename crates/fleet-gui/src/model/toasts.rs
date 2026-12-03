//! The toast stack's cards, and the one toast fleet shows: a committed Canopy
//! account change (`CanopyAccount.last_change`). Pure Rust: no GPUI. The
//! stack is `ui/toast.rs`; its timer is `AppState`'s (`state/toasts.rs`).
//!
//! A Canopy change toasts once per increase of its `seq`. The first value
//! seen from a daemon process (each read carries the daemon that answered it)
//! is the baseline and toasts nothing; a reconnect to the same daemon keeps
//! it. The daemon records only committed changes, so a pending or cancelled
//! sign-in never toasts, and the card names the account the change committed
//! even when a newer sign-in is already pending. Whoever made the change, it
//! toasts the same way.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::time::Duration;

use fleet_core::canopy::{CanopyAccountChange, CanopyChangeKind, CanopyIdentity};

/// How long a card stays while the window is active and not pointed at
/// (Canopy's `toastStackLifetimeMs`).
pub const TOAST_LIFETIME: Duration = Duration::from_secs(6);

/// The most cards kept; a new one past it drops the oldest.
pub const MAX_TOASTS: usize = 3;

/// What a card is about: its glyph's ink. Nothing else exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToastTone {
    /// Plain information.
    Neutral,
    /// Something the person should check.
    Attention,
    /// Something worked.
    Positive,
}

/// One card: a title over a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Toast {
    /// Its number in the stack, never reused.
    pub id: u64,
    /// Its glyph.
    pub tone: ToastTone,
    /// What happened.
    pub title: String,
    /// Who or what it happened to.
    pub message: Option<String>,
}

/// The cards shown, oldest first, and what holds their clock.
#[derive(Debug, Default)]
pub struct Toasts {
    cards: VecDeque<Toast>,
    next: u64,
    /// The pointer is over the stack.
    pub hovered: bool,
    /// The last Canopy change seen: `None` until the baseline (the first read
    /// from a daemon process), `Some(0)` when that baseline had no change.
    canopy_seen: Option<u64>,
    /// The daemon process the baseline came from.
    canopy_daemon: Option<crate::bridge::DaemonId>,
}

impl Toasts {
    /// The cards, oldest first.
    pub fn cards(&self) -> impl DoubleEndedIterator<Item = &Toast> {
        self.cards.iter()
    }

    /// Whether no card shows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cards.is_empty()
    }

    /// Adds a card; returns its number.
    pub fn push(&mut self, tone: ToastTone, title: String, message: Option<String>) -> u64 {
        self.next += 1;
        if self.cards.len() == MAX_TOASTS {
            self.cards.pop_front();
        }
        self.cards.push_back(Toast {
            id: self.next,
            tone,
            title,
            message,
        });
        self.next
    }

    /// Removes card `id`; returns whether it was shown.
    pub fn dismiss(&mut self, id: u64) -> bool {
        let before = self.cards.len();
        self.cards.retain(|card| card.id != id);
        // The stack leaves with its last card, before it can report the
        // pointer leaving: forget the hover, or no later card would time out.
        if self.cards.is_empty() {
            self.hovered = false;
        }
        self.cards.len() != before
    }

    /// Takes the `last_change` of an account read that was just applied, and
    /// the daemon process that answered it; returns the card it adds, if any.
    /// A read from another daemon than the baseline's (the first one, or a
    /// restarted daemon, whose `seq` starts again) is the new baseline. The
    /// daemon comes with the read itself, so no connection event can race it,
    /// and a reconnect to the same daemon keeps the baseline: a change made
    /// while disconnected still toasts.
    pub fn canopy_read(
        &mut self,
        daemon: Option<crate::bridge::DaemonId>,
        change: Option<&CanopyAccountChange>,
    ) -> Option<u64> {
        if daemon.is_some() && daemon != self.canopy_daemon {
            self.canopy_daemon = daemon;
            self.canopy_seen = None;
        }
        let seq = change.map_or(0, |c| c.seq);
        let seen = self.canopy_seen.replace(seq);
        let skipped = match seen {
            Some(seen) if seq > seen => seq - seen,
            // The baseline, the same change again, or another daemon run.
            _ => return None,
        };
        let (tone, title, message) = canopy_card(change?, skipped);
        Some(self.push(tone, title, Some(message)))
    }
}

/// `email · organization`, or the email alone.
fn identity(who: Option<&CanopyIdentity>) -> String {
    match who {
        Some(CanopyIdentity {
            email,
            organization: Some(org),
        }) => format!("{email} · {org}"),
        Some(CanopyIdentity { email, .. }) => email.clone(),
        None => "an unknown account".to_owned(),
    }
}

/// The card for `change`, the last of `count` changes since the last seen.
fn canopy_card(change: &CanopyAccountChange, count: u64) -> (ToastTone, String, String) {
    let account = identity(change.account.as_ref());
    let (tone, title, mut message) = match change.kind {
        CanopyChangeKind::SignedIn => (ToastTone::Positive, "Signed in to Canopy", account),
        CanopyChangeKind::Replaced => {
            let previous = change
                .previous
                .as_ref()
                .map_or("another account", |p| p.email.as_str());
            (
                ToastTone::Attention,
                "Canopy account changed",
                format!("{previous} → {account}"),
            )
        }
        CanopyChangeKind::SignedOut => (
            ToastTone::Neutral,
            "Signed out of Canopy",
            identity(change.previous.as_ref()),
        ),
        // A kind newer than this app: say what is known.
        CanopyChangeKind::Unknown => (ToastTone::Attention, "Canopy account changed", account),
    };
    if count > 1 {
        let _ = write!(message, " (latest of {count} changes)");
    }
    (tone, title.to_owned(), message)
}
