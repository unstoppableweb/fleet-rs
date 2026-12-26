//! Remote Control: this daemon as a host of Canopy's direct remote-control
//! protocol (ARCHITECTURE §10b, "Remote Control: the host").
//!
//! These are the public, credential-free shapes of `get_remote_control` and
//! the methods that change it. The identity key, the pairing secret and the
//! remote secret never appear here; the one pairing link is redacted in
//! `Debug`.

use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};

use crate::{Change, Timestamp, model::PermissionMode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessagingChannel {
    Slack,
    Telegram,
    Discord,
}

impl MessagingChannel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Slack => "slack",
            Self::Telegram => "telegram",
            Self::Discord => "discord",
        }
    }
}

/// Checks the byte length of a Slack thread or user message ID.
pub fn valid_slack_id(id: &str) -> bool {
    (1..=1024).contains(&id.len())
}

/// Maximum UTF-8 byte length of a hosted client message ID (`userMessageId`).
pub const MAX_HOSTED_MESSAGE_ID_BYTES: usize = 256;

/// Checks that a hosted client message ID is non-empty, not blank, within
/// [`MAX_HOSTED_MESSAGE_ID_BYTES`], and free of control characters.
#[must_use]
pub fn valid_hosted_message_id(id: &str) -> bool {
    !id.trim().is_empty()
        && id.len() <= MAX_HOSTED_MESSAGE_ID_BYTES
        && !id.chars().any(char::is_control)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessagingMode {
    #[default]
    Ask,
    AcceptEdits,
    FullAccess,
}

impl MessagingMode {
    pub const fn session_mode(self) -> PermissionMode {
        match self {
            Self::Ask => PermissionMode::Ask,
            Self::AcceptEdits => PermissionMode::AcceptEdits,
            Self::FullAccess => PermissionMode::FullAccess,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::AcceptEdits => "accept_edits",
            Self::FullAccess => "full_access",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionChannel {
    Slack,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelSettings {
    pub enabled: bool,
    pub worktree: Option<crate::WorktreeId>,
    pub model: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl ChannelSettings {
    pub fn mode(&self) -> MessagingMode {
        let mode = self.extra.get("permission_mode");
        match mode.and_then(serde_json::Value::as_str) {
            Some("accept_edits") => MessagingMode::AcceptEdits,
            Some("full_access") => MessagingMode::FullAccess,
            _ => MessagingMode::Ask,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteMessaging {
    pub master: bool,
    #[serde(
        default = "default_channels",
        deserialize_with = "deserialize_channels"
    )]
    pub channels: BTreeMap<String, ChannelSettings>,
}

fn default_channels() -> BTreeMap<String, ChannelSettings> {
    use MessagingChannel::{Discord, Slack, Telegram};
    [Slack, Telegram, Discord]
        .map(|channel| (channel.as_str().to_owned(), ChannelSettings::default()))
        .into()
}

fn deserialize_channels<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<BTreeMap<String, ChannelSettings>, D::Error> {
    let mut channels = default_channels();
    channels.extend(BTreeMap::<String, ChannelSettings>::deserialize(input)?);
    Ok(channels)
}

fn permission_change<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<(PermissionChannel, MessagingMode), D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Fields {
        channel: PermissionChannel,
        permission_mode: MessagingMode,
    }
    let fields = Fields::deserialize(input)?;
    Ok((fields.channel, fields.permission_mode))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum MessagingChange {
    Master {
        enabled: bool,
    },
    #[serde(deserialize_with = "permission_change")]
    PermissionMode {
        channel: PermissionChannel,
        permission_mode: MessagingMode,
    },
    Channel {
        channel: MessagingChannel,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        enabled: Option<bool>,
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        worktree: Change<crate::WorktreeId>,
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        model: Change<String>,
    },
}

impl Default for RemoteMessaging {
    fn default() -> Self {
        let mut settings = Self {
            master: true,
            channels: default_channels(),
        };
        settings.set_slack_mode(MessagingMode::Ask);
        settings
    }
}

impl RemoteMessaging {
    pub fn set_slack_mode(&mut self, mode: MessagingMode) {
        let slack = self.channels.entry("slack".into()).or_default();
        slack
            .extra
            .insert("permission_mode".into(), mode.as_str().into());
    }

    pub fn active(&self, channel: MessagingChannel) -> bool {
        self.master
            && self
                .channels
                .get(channel.as_str())
                .is_some_and(|target| target.enabled && target.worktree.is_some())
    }

    pub fn apply(&mut self, change: MessagingChange) {
        match change {
            MessagingChange::Master { enabled } => self.master = enabled,
            MessagingChange::PermissionMode {
                channel: PermissionChannel::Slack,
                permission_mode,
            } => self.set_slack_mode(permission_mode),
            MessagingChange::Channel {
                channel,
                enabled,
                worktree,
                model,
            } => {
                let target = self
                    .channels
                    .entry(channel.as_str().to_owned())
                    .or_default();
                if let Some(enabled) = enabled {
                    target.enabled = enabled;
                }
                worktree.apply_to(&mut target.worktree);
                model.apply_to(&mut target.model);
            }
        }
    }
}

/// Remote Control as `get_remote_control` reports it, from memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteControl {
    /// Whether the person enabled Remote Control for this origin.
    pub enabled: bool,
    /// The device name other devices see (default `<hostname> (fleet)`).
    pub name: String,
    /// Where the host stands.
    pub state: RemoteState,
    /// The paired devices, oldest first.
    #[serde(default)]
    pub devices: Vec<RemoteDevice>,
    /// The live control sessions.
    #[serde(default)]
    pub sessions: Vec<RemoteSession>,
    /// The pairing window and the code requests waiting for the person.
    #[serde(default)]
    pub pairing: RemotePairing,
}

/// Where the Remote Control host stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RemoteState {
    /// Remote Control is disabled: no relay socket and no task.
    Off,
    /// Enabled, but Canopy is signed out or its sign-in expired.
    SignedOut,
    /// Enabled and signed in; the relay connection is being set up.
    Connecting,
    /// Connected to the relay and visible to the account's devices.
    Online,
    /// Enabled, but the host cannot run.
    Error {
        /// Why.
        reason: RemoteErrorReason,
        /// A short public detail, such as the relay token route's error code.
        /// Never a secret or a server body.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    /// A state introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// Why an enabled host cannot run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteErrorReason {
    /// The OS keychain that seals the identity key is unavailable, locked or
    /// refused access (O14).
    StorageUnavailable,
    /// Canopy refused to mint a relay token (`detail` names its error code).
    RelayTokenRefused,
    /// The relay could not be reached.
    RelayUnreachable,
    /// Another process holds this identity on the relay.
    IdentityInUse,
    /// A reason introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// The kind of a controlling device, as the relay authenticated it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteKind {
    /// Canopy web in a browser (a person).
    Browser,
    /// Canopy web's hosted MCP agents.
    Hosted,
    /// Canopy mobile.
    Mobile,
    /// Canopy desktop's Remote access.
    Desktop,
    /// A kind introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

impl RemoteKind {
    /// The wire label (`browser`, `hosted`, ...).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Browser => "browser",
            Self::Hosted => "hosted",
            Self::Mobile => "mobile",
            Self::Desktop => "desktop",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for RemoteKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A paired device, as Canopy pins it (public data).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteDevice {
    /// The relay device id (22 base64url characters).
    pub device: String,
    /// The name the device gave when it paired.
    pub name: String,
    /// The platform it named (`darwin`, `linux`, `win32`, ...).
    pub platform: String,
    /// Its kind, from relay presence at pairing.
    pub kind: RemoteKind,
    /// When the person paired it.
    pub paired_at: Timestamp,
}

/// A live control session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteSession {
    /// An opaque id for `disconnect_remote_session`.
    pub session: String,
    /// The paired device the session is attributed to (the hosted root for a
    /// delegated session).
    pub device: String,
    /// That device's name.
    pub name: String,
    /// Its kind.
    pub kind: RemoteKind,
    /// When the session started.
    pub started_at: Timestamp,
}

/// The pairing window and the pending code requests.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePairing {
    /// When the open pairing link expires; absent while no link is open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_expires_at: Option<Timestamp>,
    /// Code requests waiting for the person's decision.
    #[serde(default)]
    pub pending: Vec<RemotePairingRequest>,
}

/// A code pairing request waiting for the person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePairingRequest {
    /// The id `decide_remote_pairing` takes.
    pub request: String,
    /// The name the controller gave.
    pub controller_name: String,
    /// Its kind, from relay presence.
    pub kind: RemoteKind,
    /// The six-digit code the person compares with the one on the controller.
    pub code: String,
    /// When the request expires.
    pub expires_at: Timestamp,
}

/// The answer to `open_remote_pairing`.
///
/// The link carries the pairing secret: it goes once to the asking client and
/// is never logged or put in an event. `Debug` redacts it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePairingLink {
    /// `https://<Canopy web>/portal/pair#device=…&secret=…`.
    pub link: String,
    /// When the window closes.
    pub expires_at: Timestamp,
}

impl fmt::Debug for RemotePairingLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePairingLink")
            .field("link", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// The host contract: plain data shared by `fleet-daemon::canopy::remote`
// (which owns the state) and `fleet-remote` (the host, which asks for it
// through its `HostEnv` trait). `fleetd` adapts one to the other. None of
// these is on fleet's wire.
// ---------------------------------------------------------------------------

/// A paired device as Canopy pins it (`kv` `remote.devices/<origin key>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinRecord {
    /// The relay device id (22 base64url characters).
    pub device_id: String,
    /// The name the device gave when it paired.
    pub name: String,
    /// The platform it named.
    pub platform: String,
    /// Its kind, from relay presence at pairing, never from its request.
    pub kind: RemoteKind,
    /// Its long-term Ed25519 public key, 43 base64url characters.
    pub public_key: String,
    /// When the person paired it.
    pub paired_at: Timestamp,
    /// The Canopy account whose host run paired it. The device is admitted
    /// only in that account's runs. A pin saved before fleet recorded the
    /// account has none, and is never admitted: it needs a new approval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
}

/// A code pairing request the host hands to the daemon. The daemon shows it
/// to the person and, on approval, pins the device before answering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRequest {
    /// The relay device id of the controller.
    pub device_id: String,
    /// Its Ed25519 public key from the handshake, 43 base64url characters.
    pub public_key: String,
    /// Its kind, from relay-authenticated presence.
    pub kind: RemoteKind,
    /// The name it gave in `pair.request`.
    pub name: String,
    /// The platform it gave in `pair.request`.
    pub platform: String,
    /// The six-digit short authentication string of the handshake.
    pub code: String,
}

/// How a code pairing request ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairingOutcome {
    /// The person approved and the pin is saved.
    Approved,
    /// The person declined.
    Declined,
    /// Nobody decided within the request's lifetime (3 minutes).
    Expired,
    /// Remote Control was disabled, the device was removed, or the request
    /// was otherwise withdrawn before the pin was saved.
    Cancelled,
    /// The pin could not be saved.
    Failed,
}

/// Why the daemon refused to admit a control session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitRefusal {
    /// The device is not paired, its key or kind differs from the pin, or it
    /// is being removed.
    NotPaired,
    /// Remote Control is off, or the host's run is over.
    Disabled,
}

/// Why a live control session must end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseEnd {
    /// The device was removed (Remove, or its own `pair.revoke`):
    /// `session.ended{revoked}`.
    Revoked,
    /// The person disconnected this session: `session.ended{disconnected}`.
    Disconnected,
    /// Remote Control was disabled or the daemon is stopping.
    Disabled,
}

/// Why a relay token could not be minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MintFailure {
    /// Canopy is signed out or its key was rejected.
    SignedOut,
    /// Canopy refused; `code` is its public error code, when it sent one.
    Refused {
        /// Canopy's error code.
        code: Option<String>,
    },
    /// The network or the server failed; retry later.
    Unavailable,
}
