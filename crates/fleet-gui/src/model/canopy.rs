//! Settings > Canopy: the Canopy cloud account fleetd signs in to, as the
//! page shows it, the one action in flight, and the words for a failure.
//! Pure Rust: no GPUI.
//!
//! The page never holds a key: fleetd keeps it sealed and reports public
//! facts only. The one sensitive value is the sign-in's `authorize_url`
//! (it carries the attempt's state and challenge): it is kept only while the
//! attempt waits for the browser, never printed by `Debug`, and dropped when
//! the attempt ends.
//!
//! One rule keeps the card true: **only reads set the account**. Every read
//! takes a number from one counter and its answer is applied only when no
//! newer read's answer has been (as the endpoint pages do, ARCHITECTURE §11).
//! An action's reply (sign-in, cancel, sign-out) never applies its own copy of
//! the account, however reads and replies interleave: it records its outcome
//! as a note and asks for a cached read, which the counter orders like any
//! other.

use std::fmt;

use fleet_core::CanopySignInId;
use fleet_core::canopy::{
    CanopyAccount, CanopyAccountState, CanopyKeyCleanup, CanopySignInResult, CanopySignInStarted,
    CanopySignOutReason, CanopySignedIn, CanopySignedOut, CanopyWebLink,
};

/// The README section a keychain problem points to.
pub const KEYCHAIN_HELP_URL: &str =
    "https://github.com/unstoppableweb/fleet-rs#secure-storage-and-the-os-keychain";
/// The section's title, as the link reads.
pub const KEYCHAIN_HELP_LABEL: &str = "Secure storage and the OS keychain";
/// What the page says when the keychain stops a sign-in.
pub const KEYCHAIN_UNAVAILABLE: &str = "fleet cannot use Canopy: the OS keychain is unavailable or locked, so a sign-in can be neither read nor stored.";
/// What the page says when this fleetd can read the account but not refresh
/// it from Canopy (it predates `refresh_canopy_account`).
pub const REFRESH_OUTDATED: &str =
    "This fleetd can't refresh from Canopy; restart it for the latest.";
/// What the page says when this fleetd cannot store the turn-signal choice.
pub const TURN_SIGNAL_OUTDATED: &str =
    "This fleetd can't change turn counting; restart it to use this switch.";
/// What the page says when this fleetd cannot store the ingest choice.
pub const INGEST_OUTDATED: &str =
    "This fleetd can't change metadata sharing; restart it to use this switch.";
/// What the page says once the browser has the Canopy web link (never the
/// link: it is a single-use signed-in credential).
pub const WEB_OPENED: &str = "Opened Canopy web in your browser.";
/// What the page says when the account changed while a web link was asked for.
pub const WEB_ACCOUNT_CHANGED: &str = "The Canopy account changed; try again.";
/// What the page says to a fleetd without the Canopy methods.
pub const OUTDATED: &str =
    "This fleetd is older than the app and cannot sign in to Canopy; restart it.";

/// Why a request failed, without a value in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CanopyFailure {
    /// The connected fleetd lacks the method (the client said `Unsupported`).
    Outdated,
    /// Anything else, in fleet's words (never a server body).
    Other(String),
}

/// What is known of the account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CanopyLoad {
    /// Not answered yet.
    #[default]
    Loading,
    /// The fleetd predates the Canopy account.
    Unsupported,
    /// What fleetd said.
    Known(CanopyAccount),
    /// The first read failed, in the failure's words.
    Failed(String),
}

/// What an action does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanopyOpKind {
    /// Read the account and its entitlements from Canopy.
    Refresh,
    /// Cancel the sign-in waiting for the browser.
    Cancel,
    /// Revoke the key and forget the sign-in.
    SignOut,
    /// Store the person's turn-signal choice (`set_canopy_telemetry`).
    TurnSignal {
        /// The choice sent.
        on: bool,
    },
    /// Store the person's telemetry-ingest choice (`set_canopy_ingest`).
    Ingest {
        /// The choice sent.
        on: bool,
    },
    /// Ask fleetd for a signed-in Canopy web link and open it.
    OpenWeb,
}

/// Why the turn signal is off whatever the person chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnSignalBlock {
    /// An organization prohibits it.
    Prohibited,
    /// A policy could not be read (unreadable, duplicated, or the server
    /// could not compute enforcement): fleet fails closed.
    Unreadable,
    /// Canopy no longer accepts the sign-in: nothing is sent.
    Expired,
}

/// The turn signal as the page shows it: the person's choice and what is
/// actually sent, which differ when something blocks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnSignal {
    /// The person's choice (`None` from fleetd is Canopy's default, on).
    pub preference: bool,
    /// Whether fleet sends it.
    pub effective: bool,
    /// What keeps it off, when something does.
    pub block: Option<TurnSignalBlock>,
}

impl TurnSignal {
    /// The turn signal of a signed-in account. Fails closed: whatever
    /// [`fleet_core::canopy::CanopyTelemetry::turn_signal_prohibited`] counts as prohibiting
    /// blocks it; only an explicit organization prohibition is named so.
    #[must_use]
    pub fn of(account: &CanopySignedIn) -> Self {
        let telemetry = &account.telemetry;
        let preference = telemetry.turn_signal.unwrap_or(true);
        let block = if telemetry.turn_signal_prohibited() {
            let explicit = telemetry.organizations.iter().any(|org| {
                org.usage_data
                    .is_some_and(|policy| policy.active_use_signal)
            });
            Some(if explicit {
                TurnSignalBlock::Prohibited
            } else {
                TurnSignalBlock::Unreadable
            })
        } else if account.expired {
            Some(TurnSignalBlock::Expired)
        } else {
            None
        };
        Self {
            preference,
            effective: preference && block.is_none(),
            block,
        }
    }
}

/// Why telemetry ingest is off whatever the person chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestBlock {
    /// An organization prohibits the metadata scope, or a policy could not
    /// be read: fleet fails closed.
    Prohibited,
    /// Canopy no longer accepts the sign-in: nothing is sent.
    Expired,
}

/// Telemetry ingest as the page shows it, as [`TurnSignal`] but off by
/// default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ingest {
    /// The person's choice (`None` from fleetd is the default, off).
    pub preference: bool,
    /// Whether fleet sends it.
    pub effective: bool,
    /// What keeps it off, when something does.
    pub block: Option<IngestBlock>,
    /// An organization requires the metadata scope (shown, never acted on).
    pub required: bool,
}

impl Ingest {
    /// Telemetry ingest of a signed-in account.
    #[must_use]
    pub fn of(account: &CanopySignedIn) -> Self {
        let telemetry = &account.telemetry;
        let preference = telemetry.ingest == Some(true);
        let block = if telemetry.ingest_prohibited() {
            Some(IngestBlock::Prohibited)
        } else if account.expired {
            Some(IngestBlock::Expired)
        } else {
            None
        };
        Self {
            preference,
            effective: preference && block.is_none(),
            block,
            required: telemetry.ingest_required(),
        }
    }
}

/// An action waiting for fleetd.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanopyOp {
    /// The number its answer carries.
    pub id: u64,
    /// What it does.
    pub kind: CanopyOpKind,
}

/// A sign-in this app started.
#[derive(Clone, PartialEq, Eq)]
enum SignIn {
    /// Asked fleetd for an attempt.
    Starting { id: u64 },
    /// Waiting for the browser.
    Waiting {
        id: u64,
        attempt: CanopySignInId,
        url: String,
    },
}

impl fmt::Debug for SignIn {
    /// Never prints the authorize page's address.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Starting { id } => f.debug_struct("Starting").field("id", id).finish(),
            Self::Waiting { id, attempt, .. } => f
                .debug_struct("Waiting")
                .field("id", id)
                .field("attempt", attempt)
                .finish_non_exhaustive(),
        }
    }
}

/// An answer about a sign-in.
#[derive(Clone, PartialEq, Eq)]
pub enum CanopySignInUpdate {
    /// fleetd made an attempt: open its page and wait.
    Started(Box<CanopySignInStarted>),
    /// The attempt ended.
    Finished(CanopySignInResult),
    /// Starting or waiting failed.
    Failed(CanopyFailure),
}

impl fmt::Debug for CanopySignInUpdate {
    /// Never prints the authorize page's address.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Started(started) => f
                .debug_struct("Started")
                .field("attempt", &started.attempt)
                .finish_non_exhaustive(),
            Self::Finished(result) => f.debug_tuple("Finished").field(result).finish(),
            Self::Failed(failure) => f.debug_tuple("Failed").field(failure).finish(),
        }
    }
}

/// Which card the page shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanopyCard<'a> {
    /// Waiting for the first answer.
    Loading,
    /// The fleetd is older than the app.
    Unsupported,
    /// The first read failed.
    Failed(&'a str),
    /// No sign-in; `keychain` when the OS keychain is why.
    SignedOut {
        /// The configured origin.
        origin: &'a str,
        /// The keychain stops any sign-in.
        keychain: bool,
    },
    /// A sign-in waits for the browser; `link` when this app holds its page.
    SigningIn {
        /// The configured origin.
        origin: &'a str,
        /// Copy link has something to copy.
        link: bool,
    },
    /// Signed in.
    SignedIn {
        /// The configured origin.
        origin: &'a str,
        /// The account.
        account: &'a CanopySignedIn,
    },
    /// Canopy rejected the key: sign in again.
    Expired {
        /// The configured origin.
        origin: &'a str,
        /// The account as last known.
        account: &'a CanopySignedIn,
    },
    /// A state from a newer fleetd.
    Unknown {
        /// The configured origin.
        origin: &'a str,
    },
}

/// The words for a sign-in that ended other than signed in; `None` for a
/// sign-in or a cancel.
#[must_use]
pub fn sign_in_failure(result: &CanopySignInResult) -> Option<String> {
    Some(match result {
        CanopySignInResult::SignedIn { .. } | CanopySignInResult::Cancelled => return None,
        CanopySignInResult::Denied => "Access was denied in the browser.".to_owned(),
        CanopySignInResult::StateMismatch => {
            "The browser's answer did not match this sign-in. Sign in again.".to_owned()
        }
        CanopySignInResult::Expired => {
            "The sign-in took longer than 10 minutes. Sign in again.".to_owned()
        }
        CanopySignInResult::Replaced => "Another sign-in replaced this one.".to_owned(),
        CanopySignInResult::ExchangeFailed {
            status: Some(status),
            ..
        } => {
            format!("Canopy refused to finish the sign-in (HTTP {status}). Sign in again.")
        }
        CanopySignInResult::ExchangeFailed { status: None, .. } => {
            "Canopy could not be reached to finish the sign-in. Sign in again.".to_owned()
        }
        CanopySignInResult::StorageUnavailable { .. } => KEYCHAIN_UNAVAILABLE.to_owned(),
        CanopySignInResult::StorageFailed { .. } => {
            "fleetd could not store the sign-in. Sign in again.".to_owned()
        }
        CanopySignInResult::Unknown => {
            "The sign-in ended in a way this app does not know. Sign in again.".to_owned()
        }
    })
}

/// The warning for a key that may still be live on Canopy, `None` when the
/// cleanup revoked every key. `what` names the key ("The key this sign-in
/// replaced").
fn cleanup_warning(what: &str, cleanup: &CanopyKeyCleanup) -> Option<String> {
    if cleanup.revoked && cleanup.unrevoked_key_ids.is_empty() {
        return None;
    }
    let why = cleanup
        .error
        .as_deref()
        .map_or_else(String::new, |error| format!(" ({error})"));
    let ids = match cleanup.unrevoked_key_ids.as_slice() {
        [] => String::new(),
        [id] => format!(" Key id: {id}."),
        ids => format!(" Key ids: {}.", ids.join(", ")),
    };
    let name = if cleanup.key_name.is_empty() {
        "the Fleet key".to_owned()
    } else {
        format!("\"{}\"", cleanup.key_name)
    };
    Some(format!(
        "{what} may still be live: Canopy did not confirm it was revoked{why}.{ids} Revoke {name} in Canopy web's API keys."
    ))
}

/// The cleanup a sign-in result carries, with what its key was.
fn sign_in_cleanup(result: &CanopySignInResult) -> Option<(&'static str, &CanopyKeyCleanup)> {
    match result {
        CanopySignInResult::SignedIn { cleanup, .. } => cleanup
            .as_ref()
            .map(|c| ("The key this sign-in replaced", c)),
        CanopySignInResult::ExchangeFailed { cleanup, .. }
        | CanopySignInResult::StorageUnavailable { cleanup }
        | CanopySignInResult::StorageFailed { cleanup } => cleanup
            .as_ref()
            .map(|c| ("The key Canopy issued for this sign-in", c)),
        _ => None,
    }
}

/// The note for a sign-in that signed in.
fn signed_in_note(account: &CanopyAccount) -> String {
    match &account.state {
        CanopyAccountState::SignedIn(signed) if !signed.account.email.is_empty() => {
            format!("Signed in to Canopy as {}.", signed.account.email)
        }
        _ => "Signed in to Canopy.".to_owned(),
    }
}

/// The Canopy section's state.
#[derive(Debug, Default)]
pub struct CanopyModel {
    load: CanopyLoad,
    /// The last number handed out.
    seq: u64,
    /// The number of the newest read applied to `load`.
    applied: u64,
    op: Option<CanopyOp>,
    sign_in: Option<SignIn>,
    /// The last failure, with what failed.
    error: Option<String>,
    /// The keychain stopped the last sign-in.
    keychain_error: bool,
    /// A key the last action left live on Canopy (a revoke Canopy did not
    /// confirm), with what to do: a warning no read can replace.
    unrevoked: Option<String>,
    /// The key the sign-out in flight is for, as the person confirmed it
    /// (name, id): the reply carries neither.
    signing_out: Option<(String, String)>,
    /// The key id of the account **Open Canopy web** was asked for: a link
    /// that answers after the account changed is never opened.
    opening_web_for: Option<String>,
    /// What to know beside the card: how the last action ended, when it
    /// ended well, or that this fleetd cannot refresh.
    info: Option<String>,
}

impl CanopyModel {
    fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Forgets how the last action ended: a new one starts.
    fn clear_notes(&mut self) {
        self.error = None;
        self.keychain_error = false;
        self.unrevoked = None;
        self.info = None;
    }

    /// What is known of the account.
    #[must_use]
    pub const fn load(&self) -> &CanopyLoad {
        &self.load
    }

    /// The action in flight.
    #[must_use]
    pub const fn op(&self) -> Option<CanopyOp> {
        self.op
    }

    /// Whether a sign-in this app started is still out.
    #[must_use]
    pub const fn signing_in(&self) -> bool {
        self.sign_in.is_some()
    }

    /// The last failure's words.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Whether the keychain stopped the last sign-in (the card links the
    /// README then).
    #[must_use]
    pub const fn keychain_error(&self) -> bool {
        self.keychain_error
    }

    /// What to know beside the card (see the field).
    #[must_use]
    pub fn info(&self) -> Option<&str> {
        self.info.as_deref()
    }

    /// The warning for a key the last action may have left live on Canopy.
    #[must_use]
    pub fn unrevoked(&self) -> Option<&str> {
        self.unrevoked.as_deref()
    }

    /// The waiting sign-in's page, for Copy link.
    #[must_use]
    pub fn authorize_url(&self) -> Option<&str> {
        match &self.sign_in {
            Some(SignIn::Waiting { url, .. }) => Some(url),
            _ => None,
        }
    }

    /// The attempt Cancel cancels: this app's, else one another client
    /// started.
    #[must_use]
    pub fn attempt(&self) -> Option<CanopySignInId> {
        match &self.sign_in {
            Some(SignIn::Waiting { attempt, .. }) => Some(*attempt),
            Some(SignIn::Starting { .. }) => None,
            None => match &self.load {
                CanopyLoad::Known(CanopyAccount {
                    state: CanopyAccountState::SigningIn { attempt, .. },
                    ..
                }) => Some(*attempt),
                _ => None,
            },
        }
    }

    /// The card to show.
    #[must_use]
    pub fn card(&self) -> CanopyCard<'_> {
        let account = match &self.load {
            CanopyLoad::Loading => return CanopyCard::Loading,
            CanopyLoad::Unsupported => return CanopyCard::Unsupported,
            CanopyLoad::Failed(why) => return CanopyCard::Failed(why),
            CanopyLoad::Known(account) => account,
        };
        let origin = account.origin.as_str();
        if self.sign_in.is_some() {
            return CanopyCard::SigningIn {
                origin,
                link: self.authorize_url().is_some(),
            };
        }
        match &account.state {
            CanopyAccountState::SignedOut { reason } => CanopyCard::SignedOut {
                origin,
                keychain: *reason == Some(CanopySignOutReason::StorageUnavailable),
            },
            CanopyAccountState::SigningIn { .. } => CanopyCard::SigningIn {
                origin,
                link: false,
            },
            CanopyAccountState::SignedIn(signed) if signed.expired => CanopyCard::Expired {
                origin,
                account: signed,
            },
            CanopyAccountState::SignedIn(signed) => CanopyCard::SignedIn {
                origin,
                account: signed,
            },
            CanopyAccountState::Unknown => CanopyCard::Unknown { origin },
        }
    }

    /// The number of the newest account read applied.
    #[must_use]
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// The latest committed account change the newest applied read carried.
    #[must_use]
    pub fn last_change(&self) -> Option<&fleet_core::canopy::CanopyAccountChange> {
        match &self.load {
            CanopyLoad::Known(account) => account.last_change.as_ref(),
            _ => None,
        }
    }

    /// Numbers a cached read (`get_canopy_account`).
    pub fn begin_read(&mut self) -> u64 {
        self.next()
    }

    /// Starts a refresh (`refresh_canopy_account`): its number, or `None`
    /// while another action is out.
    pub fn begin_refresh(&mut self) -> Option<u64> {
        self.begin(CanopyOpKind::Refresh)
    }

    fn begin(&mut self, kind: CanopyOpKind) -> Option<u64> {
        if self.op.is_some() {
            return None;
        }
        let id = self.next();
        self.op = Some(CanopyOp { id, kind });
        self.clear_notes();
        Some(id)
    }

    /// An account read (cached or refreshed) answered. Returns whether to
    /// read fleetd's cached account now: a refresh failed with no account
    /// known, and fleetd may still hold one.
    #[must_use]
    pub fn loaded(&mut self, seq: u64, result: Result<CanopyAccount, CanopyFailure>) -> bool {
        let ours = self.op.is_some_and(|op| op.id == seq);
        if ours {
            self.op = None;
        }
        if seq <= self.applied {
            return false;
        }
        match result {
            Ok(account) => {
                self.applied = seq;
                self.load = CanopyLoad::Known(account);
                if ours {
                    self.error = None;
                }
            }
            // A failed refresh never hides an account, on any fleetd: the
            // known one stays, else the cached one is read, with a note
            // beside the card. Only reads set the account.
            Err(CanopyFailure::Outdated) if ours => {
                self.info = Some(REFRESH_OUTDATED.to_owned());
                return !matches!(self.load, CanopyLoad::Known(_));
            }
            Err(CanopyFailure::Other(why)) if ours => {
                self.error = Some(format!("Couldn't refresh from Canopy ({why})."));
                return !matches!(self.load, CanopyLoad::Known(_));
            }
            // The cached read itself is missing: the "older; restart it" card,
            // which says what the refresh note would.
            Err(CanopyFailure::Outdated) => {
                self.applied = seq;
                self.load = CanopyLoad::Unsupported;
                self.info = None;
            }
            Err(CanopyFailure::Other(why)) => {
                if !matches!(self.load, CanopyLoad::Known(_)) {
                    // The error card says it; no second note.
                    self.error = None;
                    self.load = CanopyLoad::Failed(why);
                }
            }
        }
        false
    }

    /// Starts a sign-in: its number, or `None` while one or another action
    /// is out.
    pub fn begin_sign_in(&mut self) -> Option<u64> {
        if self.sign_in.is_some() || self.op.is_some() {
            return None;
        }
        let id = self.next();
        self.sign_in = Some(SignIn::Starting { id });
        self.clear_notes();
        Some(id)
    }

    /// Takes a sign-in answer. Returns the authorize page to open when the
    /// attempt just started; nothing for a stale answer. An ended sign-in
    /// leaves only a note: the account comes from the read that follows.
    pub fn sign_in_update(&mut self, id: u64, update: CanopySignInUpdate) -> Option<String> {
        let current = match &self.sign_in {
            Some(SignIn::Starting { id: at } | SignIn::Waiting { id: at, .. }) if *at == id => {
                self.sign_in.as_ref()
            }
            _ => None,
        }?;
        match update {
            CanopySignInUpdate::Started(started) => {
                if !matches!(current, SignIn::Starting { .. }) {
                    return None;
                }
                let CanopySignInStarted {
                    attempt,
                    authorize_url,
                    ..
                } = *started;
                self.sign_in = Some(SignIn::Waiting {
                    id,
                    attempt,
                    url: authorize_url.clone(),
                });
                Some(authorize_url)
            }
            CanopySignInUpdate::Finished(result) => {
                self.sign_in = None;
                // A cancel answers through this wait; the Cancel action ends too.
                if self.op.is_some_and(|op| op.kind == CanopyOpKind::Cancel) {
                    self.op = None;
                }
                self.keychain_error =
                    matches!(result, CanopySignInResult::StorageUnavailable { .. });
                if let CanopySignInResult::SignedIn { account, .. } = &result {
                    self.info = Some(signed_in_note(account));
                } else {
                    self.error = sign_in_failure(&result);
                }
                self.unrevoked = sign_in_cleanup(&result)
                    .and_then(|(what, cleanup)| cleanup_warning(what, cleanup));
                None
            }
            CanopySignInUpdate::Failed(failure) => {
                self.sign_in = None;
                self.fail(failure, "Could not sign in");
                None
            }
        }
    }

    /// An action failed: a note, never the account.
    fn fail(&mut self, failure: CanopyFailure, what: &str) {
        self.error = Some(match failure {
            CanopyFailure::Outdated => OUTDATED.to_owned(),
            CanopyFailure::Other(why) => format!("{what}: {why}"),
        });
    }

    /// Starts a cancel of the waiting sign-in: its number and attempt, or
    /// `None` when there is none or another action is out.
    pub fn begin_cancel(&mut self) -> Option<(u64, CanopySignInId)> {
        let attempt = self.attempt()?;
        let id = self.begin(CanopyOpKind::Cancel)?;
        Some((id, attempt))
    }

    /// The cancel answered (this app's sign-in also ends through its wait).
    /// Returns whether the reply ended the action, so the account is read.
    #[must_use]
    pub fn cancelled(&mut self, id: u64, result: Result<(), CanopyFailure>) -> bool {
        if self.op.is_none_or(|op| op.id != id) {
            return false;
        }
        self.op = None;
        if let Err(failure) = result {
            self.fail(failure, "Could not cancel the sign-in");
        }
        true
    }

    /// Starts **Open Canopy web**: its number, or `None` unless the account
    /// is signed in and accepted and no other action is out.
    pub fn begin_open_web(&mut self) -> Option<u64> {
        let CanopyCard::SignedIn { account, .. } = self.card() else {
            return None;
        };
        let key_id = account.key_id.clone();
        let id = self.begin(CanopyOpKind::OpenWeb)?;
        self.opening_web_for = Some(key_id);
        Some(id)
    }

    /// The web link arrived, or did not. Returns the link to hand to the
    /// browser at once: the page never keeps it (it is a single-use signed-in
    /// credential). A stale reply opens nothing, and neither does a link for
    /// an account the newest read no longer shows signed in and accepted
    /// (signed out, expired, or another key). The account is unchanged.
    pub fn web_opened(
        &mut self,
        id: u64,
        result: Result<CanopyWebLink, CanopyFailure>,
    ) -> Option<String> {
        self.op
            .filter(|op| op.id == id && op.kind == CanopyOpKind::OpenWeb)?;
        self.op = None;
        let asked_for = self.opening_web_for.take();
        match result {
            Ok(link) => {
                let same = match self.card() {
                    CanopyCard::SignedIn { account, .. } => {
                        asked_for.as_deref() == Some(account.key_id.as_str())
                    }
                    _ => false,
                };
                if !same {
                    // `link` drops here, unopened and unkept.
                    self.error = Some(WEB_ACCOUNT_CHANGED.to_owned());
                    return None;
                }
                self.info = Some(WEB_OPENED.to_owned());
                Some(link.url)
            }
            Err(failure) => {
                let why = match failure {
                    CanopyFailure::Outdated => "this fleetd is older; restart it".to_owned(),
                    // Never echo anything that looks like a link.
                    CanopyFailure::Other(why) if why.contains("://") => {
                        "the request failed".to_owned()
                    }
                    CanopyFailure::Other(why) => why,
                };
                self.error = Some(format!("Couldn't open Canopy web ({why})."));
                None
            }
        }
    }

    /// The browser could not take the link (no opener, or not a web address).
    pub fn web_not_opened(&mut self) {
        self.info = None;
        self.error = Some("Couldn't open Canopy web (no browser took the link).".to_owned());
    }

    /// Starts storing the turn-signal choice: its number, or `None` while
    /// another action is out or the switch is not free to change (no
    /// signed-in account, or something blocks the signal).
    pub fn begin_turn_signal(&mut self, on: bool) -> Option<u64> {
        self.begin_switch(CanopyOpKind::TurnSignal { on }, |signed| {
            TurnSignal::of(signed).block.is_none()
        })
    }

    /// Starts storing the ingest choice, as [`Self::begin_turn_signal`].
    pub fn begin_ingest(&mut self, on: bool) -> Option<u64> {
        self.begin_switch(CanopyOpKind::Ingest { on }, |signed| {
            Ingest::of(signed).block.is_none()
        })
    }

    /// Starts `kind` when the account is signed in and `free` for it.
    fn begin_switch(
        &mut self,
        kind: CanopyOpKind,
        free: fn(&CanopySignedIn) -> bool,
    ) -> Option<u64> {
        let free = matches!(
            &self.load,
            CanopyLoad::Known(CanopyAccount {
                state: CanopyAccountState::SignedIn(signed),
                ..
            }) if free(signed)
        );
        if !free || self.sign_in.is_some() {
            return None;
        }
        self.begin(kind)
    }

    /// The choice was stored, or not. Like every reply it never sets the
    /// account (the read it asks for does): it leaves a note. Returns
    /// whether the reply ended the action, so the account is read.
    #[must_use]
    pub fn turn_signal_set(
        &mut self,
        id: u64,
        result: Result<CanopyAccount, CanopyFailure>,
    ) -> bool {
        let Some(CanopyOp {
            kind: CanopyOpKind::TurnSignal { on },
            ..
        }) = self.op.filter(|op| op.id == id)
        else {
            return false;
        };
        self.switch_set(on, result, TURN_SIGNAL_OUTDATED, "turn counting")
    }

    /// The ingest choice was stored, or not, as [`Self::turn_signal_set`].
    #[must_use]
    pub fn ingest_set(&mut self, id: u64, result: Result<CanopyAccount, CanopyFailure>) -> bool {
        let Some(CanopyOp {
            kind: CanopyOpKind::Ingest { on },
            ..
        }) = self.op.filter(|op| op.id == id)
        else {
            return false;
        };
        self.switch_set(on, result, INGEST_OUTDATED, "metadata sharing")
    }

    /// Ends a switch's action with a note on its outcome.
    fn switch_set(
        &mut self,
        on: bool,
        result: Result<CanopyAccount, CanopyFailure>,
        outdated: &str,
        what: &str,
    ) -> bool {
        self.op = None;
        match result {
            Ok(_) => {
                self.info = Some(
                    if on {
                        "Saved your choice: On."
                    } else {
                        "Saved your choice: Off."
                    }
                    .to_owned(),
                );
            }
            Err(CanopyFailure::Outdated) => self.error = Some(outdated.to_owned()),
            Err(CanopyFailure::Other(why)) => {
                self.error = Some(format!("Could not change {what}: {why}"));
            }
        }
        true
    }

    /// Starts a sign-out (after the confirmation): its number, or `None`
    /// while another action is out.
    pub fn begin_sign_out(&mut self) -> Option<u64> {
        if self.sign_in.is_some() {
            return None;
        }
        let id = self.begin(CanopyOpKind::SignOut)?;
        self.signing_out = match &self.load {
            CanopyLoad::Known(CanopyAccount {
                state: CanopyAccountState::SignedIn(signed),
                ..
            }) => Some((
                signed.key_name.clone().unwrap_or_default(),
                signed.key_id.clone(),
            )),
            _ => None,
        };
        Some(id)
    }

    /// The sign-out answered: its outcome is a note, whatever reads landed
    /// meanwhile (a revoke Canopy did not confirm is always a warning naming
    /// the key; "revoked" is said only when Canopy confirmed it). Returns
    /// whether the reply ended the action, so the account is read.
    #[must_use]
    pub fn signed_out(&mut self, id: u64, result: Result<CanopySignedOut, CanopyFailure>) -> bool {
        if self.op.is_none_or(|op| op.id != id) {
            return false;
        }
        self.op = None;
        let key = self.signing_out.take();
        match result {
            Ok(out) => {
                // The reply has no key name or id: the confirmed account's.
                let (key_name, key_id) = key.unwrap_or_default();
                let cleanup = CanopyKeyCleanup {
                    unrevoked_key_ids: if out.revoked || key_id.is_empty() {
                        Vec::new()
                    } else {
                        vec![key_id]
                    },
                    revoked: out.revoked,
                    error: out.error,
                    key_name,
                };
                let warning = cleanup_warning("Signed out here, but the key", &cleanup);
                if warning.is_none() {
                    self.info = Some("Signed out of Canopy; the key was revoked.".to_owned());
                }
                self.unrevoked = warning;
            }
            Err(failure) => self.fail(failure, "Could not sign out"),
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::canopy::{
        CanopyAccountState, CanopyOrgPolicies, CanopyTelemetryScopes, CanopyTelemetrySyncPolicy,
    };

    use super::*;
    use crate::bridge::{demo_canopy_account, demo_canopy_signed_in};

    /// A signed-in account with ingest `choice` under one organization's
    /// telemetry-sync policy, when given.
    fn signed(choice: Option<bool>, policy: Option<CanopyTelemetrySyncPolicy>) -> CanopySignedIn {
        let mut signed = demo_canopy_signed_in(false);
        signed.telemetry.ingest = choice;
        signed.telemetry.organizations = policy
            .map(|policy| CanopyOrgPolicies {
                organization: "org_1".to_owned(),
                organization_name: "Example Org".to_owned(),
                usage_data: None,
                telemetry_sync: Some(policy),
                other_kinds: Vec::new(),
                unreadable: false,
            })
            .into_iter()
            .collect();
        signed
    }

    fn metadata() -> CanopyTelemetryScopes {
        CanopyTelemetryScopes {
            metadata: true,
            ..CanopyTelemetryScopes::default()
        }
    }

    /// A model showing `account`.
    fn showing(account: CanopySignedIn) -> CanopyModel {
        let mut model = CanopyModel::default();
        let seq = model.begin_read();
        let _ = model.loaded(
            seq,
            Ok(demo_canopy_account(CanopyAccountState::SignedIn(Box::new(
                account,
            )))),
        );
        model
    }

    #[test]
    fn ingest_is_off_unless_chosen() {
        let shown = Ingest::of(&signed(None, None));
        assert!(!shown.preference && !shown.effective && shown.block.is_none());
        assert!(Ingest::of(&signed(Some(true), None)).effective);
    }

    #[test]
    fn prohibited_ingest_is_locked_off_and_sends_nothing() {
        let prohibits = CanopyTelemetrySyncPolicy {
            scopes: CanopyTelemetryScopes::default(),
            prohibited_scopes: Some(metadata()),
        };
        let account = signed(Some(true), Some(prohibits));
        let shown = Ingest::of(&account);
        assert_eq!(shown.block, Some(IngestBlock::Prohibited));
        assert!(shown.preference && !shown.effective);
        let mut model = showing(account);
        assert_eq!(model.begin_ingest(false), None);
        // An unreadable policy fails closed the same way.
        let mut unreadable = signed(None, None);
        unreadable.telemetry.enforcement_unavailable = true;
        assert_eq!(Ingest::of(&unreadable).block, Some(IngestBlock::Prohibited));
    }

    #[test]
    fn required_ingest_is_shown_never_turned_on() {
        let requires = CanopyTelemetrySyncPolicy {
            scopes: metadata(),
            prohibited_scopes: None,
        };
        let shown = Ingest::of(&signed(None, Some(requires)));
        assert!(shown.required && !shown.preference && !shown.effective);
    }

    #[test]
    fn ingest_change_is_pending_then_fails_without_touching_the_account() {
        let mut model = showing(signed(None, None));
        let id = model.begin_ingest(true).expect("the switch is free");
        assert_eq!(
            model.op().map(|op| op.kind),
            Some(CanopyOpKind::Ingest { on: true })
        );
        assert_eq!(model.begin_ingest(false), None, "one action at a time");
        // Another kind's reply does not end it.
        assert!(!model.turn_signal_set(id, Err(CanopyFailure::Outdated)));
        assert!(model.ingest_set(id, Err(CanopyFailure::Other("refused".to_owned()))));
        assert!(model.op().is_none());
        assert_eq!(
            model.error(),
            Some("Could not change metadata sharing: refused")
        );
        let CanopyCard::SignedIn { account, .. } = model.card() else {
            panic!("the card changed");
        };
        assert!(!Ingest::of(account).preference, "the last choice stays");
    }
}
