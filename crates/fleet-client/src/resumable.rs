//! Subscriptions that survive disconnects.

use std::time::Duration;

use fleet_protocol::{Cursor, ErrorCode, GoodbyeReason, SnapshotReason, SubscriptionFilter};

use crate::client::{Client, Connector};
use crate::error::{ClientError, Result, SpawnError};
use crate::options::SpawnOptions;
use crate::subscription::{Subscription, SubscriptionItem};

/// How a [`ResumableSubscription`] reconnects.
#[derive(Debug, Clone)]
pub struct ResumeOptions {
    /// First delay between reconnect attempts.
    pub initial_backoff: Duration,
    /// Delay cap; the delay doubles after every failed attempt.
    pub max_backoff: Duration,
    /// Give up after this many consecutive failed attempts (`None` = never).
    pub max_attempts: Option<u32>,
    /// Start a daemon when none is running. Off by default: a daemon that
    /// was stopped on purpose should stay stopped.
    pub spawn: Option<SpawnOptions>,
}

impl Default for ResumeOptions {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            max_attempts: None,
            spawn: None,
        }
    }
}

/// A subscription that reconnects when its connection dies.
///
/// It resubscribes with the last durable cursor it delivered, so after a
/// dropped connection to a live daemon nothing is lost or repeated. When the
/// daemon cannot resume (it restarted: `EpochChanged`; or the cursor fell off
/// its journal: `CursorExpired`) the stream says so with
/// [`SubscriptionItem::SnapshotRequired`], and the consumer re-lists.
///
/// **Ordering guarantee:** a `SnapshotRequired` is always delivered *after*
/// the replacement subscription is live. "Subscribe, then list" therefore
/// never misses a change: list when you see the notice, and apply later
/// events on top (entity events are idempotent full upserts).
///
/// The stream ends only when reconnecting is hopeless (a fatal error such as
/// a protocol version mismatch, or [`ResumeOptions::max_attempts`] exhausted);
/// see [`ResumableSubscription::error`].
///
/// Cancelling [`ResumableSubscription::next`] is safe.
#[derive(Debug)]
pub struct ResumableSubscription {
    connector: Connector,
    filter: SubscriptionFilter,
    options: ResumeOptions,
    current: Option<Subscription>,
    /// Connection of the last subscription, reused if still up.
    client: Option<Client>,
    /// Authenticated replacement connection awaiting `Subscribe`.
    connecting: Option<Client>,
    /// Where to resume; `None` = subscribe live from the head.
    cursor: Option<Cursor>,
    /// A notice owed to the consumer once the new subscription is live.
    owed: Option<SnapshotReason>,
    reconnects: u64,
    clients: u64,
    unauthorized_retries: u8,
    error: Option<ClientError>,
}

impl ResumableSubscription {
    /// Connects (spawning a daemon if `options.spawn` says so) and
    /// subscribes.
    pub async fn connect(
        connector: &Connector,
        filter: SubscriptionFilter,
        after: Option<Cursor>,
        options: ResumeOptions,
    ) -> Result<Self> {
        let client = match &options.spawn {
            Some(spawn) => connector.connect_or_spawn(spawn).await?,
            None => connector.connect().await?,
        };
        client.subscribe_resumable(filter, after, options).await
    }

    pub(crate) fn from_first(
        connector: Connector,
        filter: SubscriptionFilter,
        first: Subscription,
        options: ResumeOptions,
    ) -> Self {
        Self {
            connector,
            filter,
            options,
            client: Some(first.client().clone()),
            connecting: None,
            cursor: Some(first.last_cursor()),
            current: Some(first),
            owed: None,
            reconnects: 0,
            clients: 0,
            unauthorized_retries: 0,
            error: None,
        }
    }

    /// The next item. Reconnects (with backoff) as needed; `None` only when
    /// reconnecting has been given up on.
    pub async fn next(&mut self) -> Option<SubscriptionItem> {
        if self.error.is_some() {
            return None;
        }
        loop {
            if self.current.is_none() && !self.resubscribe().await {
                return None;
            }
            if let Some(reason) = self.owed.take() {
                return Some(SubscriptionItem::SnapshotRequired(reason));
            }
            let Some(sub) = self.current.as_mut() else {
                continue;
            };
            let item = sub.next().await;
            let last = sub.last_cursor();
            match item {
                Some(SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged)) => {
                    // The subscription is over; replace it from the head and
                    // only then tell the consumer.
                    self.current = None;
                    self.cursor = None;
                    self.owed = Some(SnapshotReason::Lagged);
                }
                Some(item) => {
                    self.cursor = Some(last);
                    return Some(item);
                }
                None => {
                    // Disconnected: resume from the last delivered cursor.
                    self.cursor = Some(last);
                    self.current = None;
                }
            }
        }
    }

    /// The last durable cursor delivered; where the next resubscribe starts.
    #[must_use]
    pub const fn cursor(&self) -> Option<Cursor> {
        self.cursor
    }

    /// How many times the subscription has been re-established.
    #[must_use]
    pub const fn reconnects(&self) -> u64 {
        self.reconnects
    }

    /// How many times the subscription moved to a new connection (a new
    /// client and handshake). A retry on the same connected client, as after
    /// a `Lagged` notice, counts in [`Self::reconnects`] but not here.
    #[must_use]
    pub const fn clients(&self) -> u64 {
        self.clients
    }

    /// The connection the subscription currently runs on.
    #[must_use]
    pub fn client(&self) -> Option<&Client> {
        self.client.as_ref().filter(|c| c.is_connected())
    }

    /// Why the stream ended, once it has.
    #[must_use]
    pub const fn error(&self) -> Option<&ClientError> {
        self.error.as_ref()
    }

    async fn resubscribe(&mut self) -> bool {
        if self.unauthorized_retries > crate::spawn::MAX_UNAUTHORIZED_RETRIES
            && self.connecting.is_none()
        {
            self.error = Some(ClientError::Rejected(GoodbyeReason::Unauthorized));
            return false;
        }
        let mut backoff = self.options.initial_backoff;
        let mut attempts = 0u32;
        loop {
            let mut token_auth_rejected = false;
            match self.attempt(&mut token_auth_rejected).await {
                Ok((sub, same_client)) => {
                    if !same_client {
                        self.clients += 1;
                    }
                    self.connecting = None;
                    self.client = Some(sub.client().clone());
                    self.cursor = Some(sub.last_cursor());
                    self.current = Some(sub);
                    self.reconnects += 1;
                    self.unauthorized_retries = 0;
                    tracing::debug!(reconnects = self.reconnects, "subscription re-established");
                    return true;
                }
                Err(error) => {
                    attempts += 1;
                    let exhausted = self.options.max_attempts.is_some_and(|max| attempts >= max);
                    let is_unauth =
                        matches!(error, ClientError::Rejected(GoodbyeReason::Unauthorized));
                    let spent = self.unauthorized_retries > crate::spawn::MAX_UNAUTHORIZED_RETRIES
                        && self.connecting.is_none();
                    let unauth_stop = is_unauth
                        && (!token_auth_rejected
                            || self.unauthorized_retries >= crate::spawn::MAX_UNAUTHORIZED_RETRIES);
                    if is_fatal(&error) || spent || unauth_stop || exhausted {
                        self.error = Some(error);
                        return false;
                    }
                    if is_unauth {
                        self.unauthorized_retries += 1;
                    }
                    tracing::debug!(%error, attempts, ?backoff, "reconnect failed; will retry");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(self.options.max_backoff);
                }
            }
        }
    }

    /// A new subscription, and whether it runs on the client it had (still
    /// connected) rather than a new one.
    async fn attempt(&mut self, token_auth_rejected: &mut bool) -> Result<(Subscription, bool)> {
        let (client, same_client) = match (&self.client, &self.connecting) {
            (Some(client), _) if client.is_connected() => (client.clone(), true),
            (_, Some(client)) => (client.clone(), false),
            _ => match &self.options.spawn {
                Some(spawn) => (
                    crate::spawn::connect_or_spawn_detailed(
                        &self.connector,
                        spawn,
                        &mut self.unauthorized_retries,
                        token_auth_rejected,
                    )
                    .await?,
                    false,
                ),
                None => (
                    self.connector
                        .connect_detailed(&mut self.unauthorized_retries, token_auth_rejected)
                        .await?,
                    false,
                ),
            },
        };
        if !same_client {
            self.connecting = Some(client.clone());
        }
        let res = client.subscribe(self.filter.clone(), self.cursor).await;
        if res.is_err() && !same_client {
            self.connecting = None;
        }
        Ok((res?, same_client))
    }
}

/// Errors that retrying cannot fix.
pub(crate) fn is_fatal(error: &ClientError) -> bool {
    match error {
        ClientError::VersionMismatch { .. }
        | ClientError::Unsupported { .. }
        | ClientError::NamedForceUnsupported
        | ClientError::SelectUnsupported
        | ClientError::ServerIdentity(_)
        | ClientError::SessionCredentialOnlyRejected(_)
        | ClientError::Spawn(SpawnError::NotFound { .. } | SpawnError::Launch { .. }) => true,
        ClientError::Rejected(reason) => matches!(
            reason,
            GoodbyeReason::VersionMismatch | GoodbyeReason::ProtocolViolation
        ),
        ClientError::Daemon(e) => {
            matches!(e.code, ErrorCode::InvalidRequest | ErrorCode::Unsupported)
        }
        _ => false,
    }
}
