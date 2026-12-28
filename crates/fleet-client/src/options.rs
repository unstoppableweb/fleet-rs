//! Connection and spawn options.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::session_credential::SessionCredential;
use fleet_protocol::handshake::{RemoteController, RemoteSecret, feature};
use fleet_protocol::{ClientInfo, ClientKind, Codec};

/// How to connect: identity, codec, timeouts and queue sizes.
///
/// ```
/// use fleet_client::ConnectOptions;
/// use fleet_protocol::ClientKind;
/// use std::time::Duration;
///
/// let opts = ConnectOptions::new(ClientKind::Gui, "my-app")
///     .request_timeout(Some(Duration::from_secs(30)));
/// assert_eq!(opts.client.name, "my-app");
/// ```
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    /// Identity announced in `Hello`.
    pub client: ClientInfo,
    /// Identity of the calling binary, supplied at runtime. Defaults to
    /// `unknown`, which disables stale-daemon comparison for library callers.
    pub build_id: CompactString,
    /// Codec this client sends with (the daemon answers in the same one).
    /// `MessagePack` by default; `Json` is handy for debugging.
    pub codec: Codec,
    /// Deadline for `Hello` -> `Welcome`.
    pub handshake_timeout: Duration,
    /// Interval between `LeaseRenew` frames while the connection is
    /// otherwise idle (the daemon's TTL is 60 s).
    pub lease_interval: Duration,
    /// Default client-side timeout for requests (`None` = wait forever).
    pub request_timeout: Option<Duration>,
    /// Capacity of the outbound queue, in messages. A full queue makes
    /// senders wait.
    pub outbound_queue: usize,
    /// Capacity of each subscription's queue, in items. A subscriber that
    /// falls this far behind is told to re-list (`SnapshotRequired`).
    pub subscription_queue: usize,
    /// Session-scoped proof used when fleetd provided a session credential.
    /// Defaults from [`SessionCredential::from_env`].
    pub session_credential: Option<SessionCredential>,
    /// Per-run proof for the in-process Remote Control host. When set, the
    /// handshake announces `ClientKind::Remote` regardless of `client.kind`.
    pub remote: Option<RemoteAuth>,
    /// The data roots of the daemons above this process
    /// (`$FLEET_SESSION_HOME`: the daemon that issued `session_credential`,
    /// then the daemons that one runs under). A client inside an agent
    /// session never spawns any of them: starting the person's daemon is the
    /// person's to do. Defaults from the environment.
    pub session_homes: Vec<std::path::PathBuf>,
    /// The daemons above this process could not name their roots
    /// (`$FLEET_SESSION_HOME` is `?`): start no daemon at all. Defaults from
    /// the environment.
    pub session_homes_unknown: bool,
    /// Features announced in `Hello::features`: the newer shapes this client
    /// decodes and handles. By default every one this library knows
    /// ([`feature::APPROVAL_QUESTIONS`], [`feature::APPROVAL_PLAN`],
    /// [`feature::TURN_OUTCOMES`]); a client that cannot show one of them
    /// leaves it out of [`ConnectOptions::features`] and is sent the
    /// downgraded form.
    pub features: Vec<CompactString>,
}

/// Authentication for the in-process Remote Control host.
#[derive(Clone)]
pub struct RemoteAuth {
    /// The per-run secret, held only in memory.
    pub secret: Arc<RemoteSecret>,
    /// The controller it acts for, or `None` for the host's own connection.
    pub controller: Option<RemoteController>,
}

impl std::fmt::Debug for RemoteAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteAuth")
            .field("controller", &self.controller)
            .finish_non_exhaustive()
    }
}

impl ConnectOptions {
    /// Defaults for a client of the given kind and name.
    #[must_use]
    pub fn new(kind: ClientKind, name: impl Into<CompactString>) -> Self {
        Self {
            client: ClientInfo {
                kind,
                name: name.into(),
                version: env!("CARGO_PKG_VERSION").into(),
            },
            build_id: fleet_core::build_id::UNKNOWN.into(),
            codec: Codec::MessagePack,
            handshake_timeout: Duration::from_secs(10),
            lease_interval: Duration::from_secs(15),
            request_timeout: None,
            outbound_queue: 256,
            subscription_queue: 1024,
            session_credential: SessionCredential::from_env(),
            remote: None,
            session_homes: fleet_core::session_credential::session_homes_from_env(),
            session_homes_unknown: fleet_core::session_credential::session_homes_unknown_from_env(),
            features: vec![
                feature::APPROVAL_QUESTIONS.into(),
                feature::APPROVAL_PLAN.into(),
                feature::TURN_OUTCOMES.into(),
                feature::SESSION_LIFECYCLE.into(),
                feature::SESSION_ACCOUNTS.into(),
                feature::SESSION_HANDOFF.into(),
                feature::SESSION_LABELS.into(),
                feature::WORKTREE_PULL_REQUEST.into(),
                feature::SCHEDULED_SENDS.into(),
                feature::WORKTREE_GROUPS.into(),
                feature::ENDPOINT_API_EXTENSIONS.into(),
                feature::SESSION_COMPACT_THREAD.into(),
            ],
        }
    }

    /// Proves this daemon run's Remote Control secret, optionally for a
    /// controller. `None` identifies the host's own read mirror.
    #[must_use]
    pub fn remote(
        mut self,
        secret: Arc<RemoteSecret>,
        controller: Option<RemoteController>,
    ) -> Self {
        self.remote = Some(RemoteAuth { secret, controller });
        self
    }

    /// Sets this program's build identity for stale-daemon comparison.
    #[must_use]
    pub fn build_id(mut self, build_id: impl Into<CompactString>) -> Self {
        self.build_id = build_id.into();
        self
    }

    /// Sets the features announced in `Hello`.
    #[must_use]
    pub fn features(mut self, features: Vec<CompactString>) -> Self {
        self.features = features;
        self
    }

    /// Opts in to early queued-send responses. Use `Client::submit_turn` to decode them.
    #[must_use]
    pub fn queued_turn_replies(mut self) -> Self {
        if !self
            .features
            .iter()
            .any(|name| name == feature::QUEUED_TURN_REPLIES)
        {
            self.features.push(feature::QUEUED_TURN_REPLIES.into());
        }
        self
    }

    /// Opts in to held replies when an individual send requests one.
    #[must_use]
    pub fn held_turn_replies(mut self) -> Self {
        let held_reply = feature::HELD_TURN_REPLIES;
        if !self.features.iter().any(|name| name == held_reply) {
            self.features.push(held_reply.into());
        }
        self
    }

    /// Sets the codec this client sends with.
    #[must_use]
    pub const fn codec(mut self, codec: Codec) -> Self {
        self.codec = codec;
        self
    }

    /// Sets the default request timeout.
    #[must_use]
    pub const fn request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Sets the handshake deadline.
    #[must_use]
    pub const fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the lease renewal interval.
    #[must_use]
    pub const fn lease_interval(mut self, interval: Duration) -> Self {
        self.lease_interval = interval;
        self
    }

    /// Sets the per-subscription queue capacity.
    #[must_use]
    pub const fn subscription_queue(mut self, items: usize) -> Self {
        self.subscription_queue = items;
        self
    }
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self::new(ClientKind::Other, "fleet-client")
    }
}

/// How to start `fleetd` when none is running.
///
/// ```
/// use fleet_client::SpawnOptions;
/// use std::time::Duration;
///
/// let spawn = SpawnOptions::default().timeout(Duration::from_secs(5));
/// assert!(spawn.fleetd_bin.is_none());
/// ```
#[derive(Debug, Clone)]
pub struct SpawnOptions {
    /// Connect to an existing daemon without starting one.
    pub no_start: bool,
    /// The `fleetd` binary. When `None`: `$FLEETD_BIN`, then a sibling of
    /// the current executable, then `PATH`.
    pub fleetd_bin: Option<PathBuf>,
    /// Extra arguments after `--home <home>` (for example
    /// `--log-level debug`).
    pub args: Vec<OsString>,
    /// How long to wait for the daemon to start serving (also bounds waiting
    /// on another process that is already spawning one). The default is 300 s,
    /// or `FLEET_SPAWN_TIMEOUT` whole seconds when that is set.
    pub timeout: Duration,
}

impl SpawnOptions {
    /// Uses an explicit binary.
    #[must_use]
    pub fn with_bin(bin: impl Into<PathBuf>) -> Self {
        Self {
            fleetd_bin: Some(bin.into()),
            ..Self::default()
        }
    }

    /// Sets the startup timeout.
    #[must_use]
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Appends one argument for `fleetd`.
    #[must_use]
    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }
}

/// Overrides the default start budget, in whole seconds. A test harness on a
/// loaded host sets it so a slow start is not reported as a failure.
const SPAWN_TIMEOUT_ENV: &str = "FLEET_SPAWN_TIMEOUT";

impl Default for SpawnOptions {
    fn default() -> Self {
        Self {
            no_start: false,
            fleetd_bin: None,
            args: Vec::new(),
            timeout: spawn_timeout(std::env::var(SPAWN_TIMEOUT_ENV).ok().as_deref()),
        }
    }
}

/// The largest accepted `FLEET_SPAWN_TIMEOUT`, in seconds: a day. A bigger
/// budget overflows the start deadline (`Instant + Duration`) and panics.
const MAX_SPAWN_TIMEOUT_SECS: u64 = 86_400;

/// The start budget for a raw `FLEET_SPAWN_TIMEOUT` value: 300 s unless it is a
/// whole number of seconds from 1 to [`MAX_SPAWN_TIMEOUT_SECS`].
fn spawn_timeout(raw: Option<&str>) -> Duration {
    const DEFAULT: Duration = Duration::from_secs(300);
    match raw.map(|v| (v, v.parse::<u64>())) {
        None => DEFAULT,
        Some((_, Ok(secs))) if (1..=MAX_SPAWN_TIMEOUT_SECS).contains(&secs) => {
            Duration::from_secs(secs)
        }
        Some((value, _)) => {
            tracing::warn!(
                value,
                "ignoring FLEET_SPAWN_TIMEOUT: want whole seconds from 1 to 86400"
            );
            DEFAULT
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_start_budget_is_five_minutes_unless_overridden_with_whole_seconds() {
        assert_eq!(spawn_timeout(None), Duration::from_secs(300));
        assert_eq!(spawn_timeout(Some("120")), Duration::from_secs(120));
        assert_eq!(spawn_timeout(Some("0")), Duration::from_secs(300));
        assert_eq!(spawn_timeout(Some("soon")), Duration::from_secs(300));
        assert_eq!(spawn_timeout(Some("1.5")), Duration::from_secs(300));
        assert_eq!(spawn_timeout(Some("86400")), Duration::from_hours(24));
        assert_eq!(spawn_timeout(Some("86401")), Duration::from_secs(300));
        assert_eq!(
            spawn_timeout(Some("18446744073709551615")),
            Duration::from_secs(300),
            "u64::MAX seconds would overflow the start deadline"
        );
    }
}
