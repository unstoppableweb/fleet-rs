//! Typed, opaque identifiers.
//!
//! Most entities use a time-ordered ``UUIDv7``. Slot reservations use 128 random
//! bits instead. The textual form is `<prefix>_<26 chars>` using lowercase
//! base32hex without padding, which preserves the byte order of the identifier.

use std::fmt;
use std::str::FromStr;

use data_encoding::{BASE32HEX_NOPAD, Encoding};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

/// Length of the encoded UUID part of an id (16 bytes in base32 without padding).
pub(crate) const ENCODED_LEN: usize = 26;

/// Error returned when parsing an id from text fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdParseError {
    /// The prefix before `_` did not match the expected id kind.
    #[error("expected id prefix `{expected}_`, got `{got}`")]
    WrongPrefix {
        /// The prefix this id type uses.
        expected: &'static str,
        /// The text that was found instead (truncated).
        got: String,
    },
    /// The encoded part was not valid base32hex of the right length.
    #[error("malformed id body")]
    Malformed,
}

// `BASE32HEX_NOPAD` encodes upper case; we lower-case on output and
// upper-case on input instead of building a custom spec at runtime.
const ENCODING: Encoding = BASE32HEX_NOPAD;

/// Encodes the UUID body into a stack buffer (lowercase base32hex).
pub(crate) fn encode_body(uuid: Uuid) -> [u8; ENCODED_LEN] {
    let mut buf = [0u8; ENCODED_LEN];
    ENCODING.encode_mut(uuid.as_bytes(), &mut buf);
    buf.make_ascii_lowercase();
    buf
}

/// Longest id text: 4-char prefix + `_` + body.
const MAX_TEXT_LEN: usize = 4 + 1 + ENCODED_LEN;

/// Writes `<prefix>_<body>` into a stack buffer; returns the used length.
pub(crate) fn encode_text(prefix: &str, uuid: Uuid, out: &mut [u8; MAX_TEXT_LEN]) -> usize {
    let p = prefix.len();
    out[..p].copy_from_slice(prefix.as_bytes());
    out[p] = b'_';
    out[p + 1..p + 1 + ENCODED_LEN].copy_from_slice(&encode_body(uuid));
    p + 1 + ENCODED_LEN
}

pub(crate) fn decode_uuid(body: &str) -> Result<Uuid, IdParseError> {
    let src: &[u8; ENCODED_LEN] = body
        .as_bytes()
        .try_into()
        .map_err(|_| IdParseError::Malformed)?;
    let mut upper = *src;
    upper.make_ascii_uppercase();
    let mut bytes = [0u8; 16];
    ENCODING
        .decode_mut(&upper, &mut bytes)
        .map_err(|_| IdParseError::Malformed)?;
    Ok(Uuid::from_bytes(bytes))
}

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $prefix:literal) => {
        define_id!($(#[$meta])* $name, $prefix, Uuid::now_v7());
    };
    ($(#[$meta:meta])* $name:ident, $prefix:literal, $uuid:expr) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            /// Textual prefix of this id kind.
            pub const PREFIX: &'static str = $prefix;

            /// Generates a fresh id.
            #[must_use]
            pub fn new() -> Self {
                Self($uuid)
            }

            /// Wraps an existing UUID (e.g. read back from storage).
            #[must_use]
            pub const fn from_uuid(uuid: Uuid) -> Self {
                Self(uuid)
            }

            /// The underlying UUID.
            #[must_use]
            pub const fn as_uuid(&self) -> Uuid {
                self.0
            }

            /// The raw 16 bytes, for compact storage keys.
            #[must_use]
            pub const fn as_bytes(&self) -> &[u8; 16] {
                self.0.as_bytes()
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut buf = [0u8; MAX_TEXT_LEN];
                let n = encode_text($prefix, self.0, &mut buf);
                f.write_str(std::str::from_utf8(&buf[..n]).map_err(|_| fmt::Error)?)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(self, f)
            }
        }

        impl FromStr for $name {
            type Err = IdParseError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s.split_once('_') {
                    Some(($prefix, body)) => decode_uuid(body).map(Self),
                    _ => Err(IdParseError::WrongPrefix {
                        expected: $prefix,
                        got: s.chars().take(16).collect(),
                    }),
                }
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut buf = [0u8; MAX_TEXT_LEN];
                let n = encode_text($prefix, self.0, &mut buf);
                let text = std::str::from_utf8(&buf[..n]).map_err(serde::ser::Error::custom)?;
                serializer.serialize_str(text)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Visitor;
                impl serde::de::Visitor<'_> for Visitor {
                    type Value = $name;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        write!(f, "a `{}_` id string", $prefix)
                    }
                    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<$name, E> {
                        v.parse().map_err(E::custom)
                    }
                }
                deserializer.deserialize_str(Visitor)
            }
        }
    };
}

define_id!(
    /// Identifies a [`Project`](crate::model::Project).
    ProjectId,
    "prj"
);
define_id!(
    /// Identifies a [`Worktree`](crate::model::Worktree).
    WorktreeId,
    "wt"
);
define_id!(
    /// Identifies a [`Session`](crate::model::Session) (an agent conversation).
    SessionId,
    "ses"
);
define_id!(
    /// Identifies one turn within a session.
    TurnId,
    "turn"
);
define_id!(
    /// Identifies one broker grant of a delegation slot.
    ReservationId,
    "rsv",
    Uuid::from_bytes(rand::random())
);
define_id!(
    /// Identifies a transcript item (message, tool call, …) within a session.
    ItemId,
    "item"
);
define_id!(
    /// Identifies a pending request to the user (approval, question).
    RequestId,
    "req"
);
define_id!(
    /// Identifies a durable unit of accepted work in the operations ledger.
    OperationId,
    "op"
);
define_id!(
    /// Identifies an [`EndpointProfile`](crate::endpoint::EndpointProfile).
    EndpointId,
    "ep"
);

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn display_has_prefix_and_fixed_length() {
        let id = SessionId::new();
        let s = id.to_string();
        assert!(s.starts_with("ses_"));
        assert_eq!(s.len(), 4 + ENCODED_LEN);
        assert_eq!(s, s.to_ascii_lowercase());
    }

    #[test]
    fn wrong_prefix_is_rejected() {
        let s = SessionId::new().to_string();
        let err = s.parse::<ProjectId>().unwrap_err();
        assert!(matches!(
            err,
            IdParseError::WrongPrefix {
                expected: "prj",
                ..
            }
        ));
    }

    #[test]
    fn malformed_body_is_rejected() {
        assert_eq!("ses_abc".parse::<SessionId>(), Err(IdParseError::Malformed));
        assert_eq!(
            "ses_zzzzzzzzzzzzzzzzzzzzzzzzzz".parse::<SessionId>(),
            Err(IdParseError::Malformed)
        );
    }

    #[test]
    fn text_order_matches_creation_order() {
        let ids: Vec<SessionId> = (0..64).map(|_| SessionId::new()).collect();
        let mut by_text: Vec<String> = ids.iter().map(ToString::to_string).collect();
        by_text.sort();
        let in_order: Vec<String> = ids.iter().map(ToString::to_string).collect();
        assert_eq!(by_text, in_order);
    }

    #[test]
    fn serde_json_and_msgpack_round_trip() {
        let id = WorktreeId::new();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{id}\""));
        assert_eq!(serde_json::from_str::<WorktreeId>(&json).unwrap(), id);
        let mp = rmp_serde::to_vec_named(&id).unwrap();
        assert_eq!(rmp_serde::from_slice::<WorktreeId>(&mp).unwrap(), id);
    }

    proptest! {
        #[test]
        fn any_uuid_round_trips(bytes in any::<[u8; 16]>()) {
            let id = ItemId::from_uuid(Uuid::from_bytes(bytes));
            prop_assert_eq!(id.to_string().parse::<ItemId>().unwrap(), id);
        }
    }
}

define_id!(
    /// Identifies a managed MCP OAuth sign-in attempt.
    McpSignInId,
    "msi"
);

define_id!(
    /// Identifies a Canopy cloud sign-in attempt.
    CanopySignInId,
    "csi"
);

define_id!(
    /// Identifies a [`ScheduledSend`](crate::scheduled::ScheduledSend).
    ScheduledSendId,
    "sch"
);

define_id!(
    /// Identifies a [`WorktreeGroup`](crate::group::WorktreeGroup).
    WorktreeGroupId,
    "grp"
);

define_id!(
    /// Identifies a [`Watch`](crate::watch::Watch).
    WatchId,
    "wat"
);

define_id!(
    /// Identifies a [`WatchBatch`](crate::watch::WatchBatch): one notice sent
    /// to a watcher.
    WatchBatchId,
    "wab"
);
