//! Device identities as the relay and the handshake name them (wire spec §2.3,
//! §2.5, §3).

use std::fmt;

use ring::digest;
use serde::{Deserialize, Serialize};

use crate::b64;

/// A device id: base64url of the first 16 bytes of SHA-256 of the raw Ed25519
/// public key, 22 characters (`/^[A-Za-z0-9_-]{22}$/`).
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DeviceId(String);

/// A string that is not a 22-character base64url device id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a device id")]
pub struct InvalidDeviceId;

impl DeviceId {
    /// The id's length on the wire.
    pub const LEN: usize = 22;

    /// Parses a device id, checking only its shape (the relay's rule).
    pub fn parse(value: &str) -> Result<Self, InvalidDeviceId> {
        if value.len() == Self::LEN && value.bytes().all(is_base64url_byte) {
            Ok(Self(value.to_owned()))
        } else {
            Err(InvalidDeviceId)
        }
    }

    /// The id as its 22 ASCII characters.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for DeviceId {
    type Error = InvalidDeviceId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() == Self::LEN && value.bytes().all(is_base64url_byte) {
            Ok(Self(value))
        } else {
            Err(InvalidDeviceId)
        }
    }
}

impl From<DeviceId> for String {
    fn from(id: DeviceId) -> Self {
        id.0
    }
}

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeviceId({})", self.0)
    }
}

/// A raw 32-byte Ed25519 public key; 43 base64url characters on the wire.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PublicKey([u8; 32]);

/// A string that is not a 43-character base64url Ed25519 key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not an Ed25519 public key")]
pub struct InvalidPublicKey;

impl PublicKey {
    /// Wraps raw key bytes.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parses the wire form: 43 base64url characters, decoded the way Node
    /// does (unused trailing bits ignored), since Canopy's schemas check only
    /// `/^[A-Za-z0-9_-]{43}$/`.
    pub fn parse(value: &str) -> Result<Self, InvalidPublicKey> {
        if value.len() != 43 {
            return Err(InvalidPublicKey);
        }
        b64::decode_lenient(value)
            .and_then(|bytes| bytes.try_into().ok())
            .map(Self)
            .ok_or(InvalidPublicKey)
    }

    /// The raw key.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The canonical wire form (43 characters).
    pub fn to_base64url(&self) -> String {
        b64::encode(&self.0)
    }

    /// The device id this key hashes to.
    pub fn device_id(&self) -> DeviceId {
        let hash = digest::digest(&digest::SHA256, &self.0);
        DeviceId(b64::encode(&hash.as_ref()[..16]))
    }

    /// Verifies a pure Ed25519 (RFC 8032) signature by this key.
    pub fn verify(&self, message: &[u8], signature: &[u8]) -> bool {
        ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, &self.0)
            .verify(message, signature)
            .is_ok()
    }
}

impl TryFrom<String> for PublicKey {
    type Error = InvalidPublicKey;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<PublicKey> for String {
    fn from(key: PublicKey) -> Self {
        key.to_base64url()
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PublicKey({})", self.to_base64url())
    }
}

/// What kind of device a relay connection is; absent on the wire means
/// [`DeviceKind::Desktop`] (wire spec §2.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeviceKind {
    /// Canopy desktop, and every legacy token without a kind.
    #[default]
    Desktop,
    /// Canopy mobile ("Computer connect").
    Mobile,
    /// Canopy web in a browser.
    Browser,
    /// Canopy's hosted (MCP agent) controllers.
    Hosted,
}

impl DeviceKind {
    /// The kind's wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Desktop => "desktop",
            Self::Mobile => "mobile",
            Self::Browser => "browser",
            Self::Hosted => "hosted",
        }
    }
}

/// A device's platform as Canopy names it (`process.platform`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    /// macOS.
    Darwin,
    /// Windows.
    Win32,
    /// Linux.
    Linux,
}

impl Platform {
    /// The platform this process runs on (Linux for anything not macOS or
    /// Windows, as Canopy's schema has no other value).
    pub const fn current() -> Self {
        if cfg!(target_os = "macos") {
            Self::Darwin
        } else if cfg!(windows) {
            Self::Win32
        } else {
            Self::Linux
        }
    }

    /// The platform's wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Darwin => "darwin",
            Self::Win32 => "win32",
            Self::Linux => "linux",
        }
    }
}

/// A device as the relay announces it (`DeviceInfo`, wire spec §2.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceInfo {
    /// The device id; must equal [`PublicKey::device_id`] of `public_key`.
    pub device_id: DeviceId,
    /// Display name, 1 to 120 UTF-16 code units.
    pub name: String,
    /// The device's platform.
    pub platform: Platform,
    /// The device kind; `None` (absent) means desktop. A host sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<DeviceKind>,
    /// The app version, 1 to 64 UTF-16 code units.
    pub app_version: String,
    /// The device's long-term Ed25519 key.
    pub public_key: PublicKey,
    /// Whether the device takes incoming remote control.
    pub accepts_remote_control: bool,
}

impl DeviceInfo {
    /// The kind, with absent meaning desktop.
    pub fn kind(&self) -> DeviceKind {
        self.kind.unwrap_or_default()
    }

    /// Whether every field meets Canopy's schema and the key hashes to the id.
    /// Canopy mobile drops its relay over a desktop-kind peer that fails this,
    /// so a host checks its own before sending it.
    pub fn is_valid(&self) -> bool {
        let units = |s: &str| s.encode_utf16().count();
        (1..=120).contains(&units(&self.name))
            && (1..=64).contains(&units(&self.app_version))
            && self.public_key.device_id() == self.device_id
    }
}

fn is_base64url_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
}
