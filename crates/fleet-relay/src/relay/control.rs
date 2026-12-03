//! JSON control frames for relay WebSocket text messages (wire spec §2.3).

use serde::{Deserialize, Serialize};

use crate::device::{DeviceId, DeviceInfo};

/// Messages sent by this host to the relay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum ClientMessage {
    /// Registers the host device after the WebSocket upgrade.
    Hello {
        /// The host metadata; legacy desktop hosts omit `kind`.
        device: DeviceInfo,
    },
    /// Updates the host's presence metadata.
    #[serde(rename = "device.update")]
    DeviceUpdate {
        /// Updated host metadata.
        device: DeviceInfo,
    },
    /// Requests a JSON-level keepalive response.
    Ping {
        /// The timestamp echoed by the relay.
        #[serde(rename = "sentAt")]
        sent_at: f64,
    },
}

/// Messages sent by the relay to this host.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum ServerMessage {
    /// Confirms registration and supplies the current peer snapshot.
    Ready {
        /// The device identity accepted by the relay.
        #[serde(rename = "deviceId")]
        device_id: DeviceId,
        /// Capabilities supported by the relay; omitted by older relays.
        #[serde(default)]
        features: Vec<String>,
        /// Raw peer values so one malformed peer does not reject valid siblings.
        peers: Vec<serde_json::Value>,
    },
    /// Announces a new or updated peer.
    #[serde(rename = "peer.online")]
    PeerOnline {
        /// Raw peer metadata, validated by the client after decoding the message.
        peer: serde_json::Value,
    },
    /// Announces that a registered peer disconnected.
    #[serde(rename = "peer.offline")]
    PeerOffline {
        /// The disconnected peer's identity.
        #[serde(rename = "deviceId")]
        device_id: DeviceId,
    },
    /// Says that the relay could not deliver a frame to this peer.
    Undeliverable {
        /// The unavailable destination's identity.
        #[serde(rename = "deviceId")]
        device_id: DeviceId,
    },
    /// Responds to the client's JSON-level keepalive.
    Pong {
        /// The timestamp received in the ping.
        #[serde(rename = "sentAt")]
        sent_at: f64,
    },
    /// Reports a relay protocol or account error.
    Error {
        /// Machine-readable relay error category.
        code: ErrorCode,
        /// Human-readable relay diagnostic.
        message: String,
    },
    /// A message type this client does not know (a newer relay); ignored.
    #[serde(other)]
    Unknown,
}

/// A structured error code carried by a relay `error` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ErrorCode {
    /// The token or announced device was not authorized.
    Unauthorized,
    /// A control or data message violated the wire contract.
    InvalidMessage,
    /// A rate limit rejected an update.
    RateLimited,
    /// A newer connection replaced this device's socket.
    Replaced,
    /// The account reached its connected-device limit.
    TooManyDevices,
    /// A code this client does not know (a newer relay); advisory.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::{device::Platform, identity::Identity};

    fn device() -> DeviceInfo {
        let pkcs8 = Identity::generate_pkcs8().unwrap();
        let identity = Identity::from_pkcs8(&pkcs8).unwrap();
        let public_key = *identity.public_key();
        DeviceInfo {
            device_id: public_key.device_id(),
            name: "Computer".to_owned(),
            platform: Platform::Linux,
            kind: None,
            app_version: "1.2.3".to_owned(),
            public_key,
            accepts_remote_control: true,
        }
    }

    fn expected_device(device: &DeviceInfo) -> Value {
        json!({
            "deviceId": device.device_id.as_str(),
            "name": "Computer",
            "platform": "linux",
            "appVersion": "1.2.3",
            "publicKey": device.public_key.to_base64url(),
            "acceptsRemoteControl": true
        })
    }

    #[test]
    fn client_messages_match_the_wire_contract_in_both_directions() {
        let device = device();
        let device_json = expected_device(&device);
        let cases = [
            (
                ClientMessage::Hello {
                    device: device.clone(),
                },
                json!({"type":"hello", "device":device_json}),
            ),
            (
                ClientMessage::DeviceUpdate { device },
                json!({"type":"device.update", "device":device_json}),
            ),
            (
                ClientMessage::Ping { sent_at: 12.5 },
                json!({"type":"ping", "sentAt":12.5}),
            ),
        ];

        for (message, expected) in cases {
            assert_eq!(serde_json::to_value(&message).unwrap(), expected);
            assert_eq!(
                serde_json::from_value::<ClientMessage>(expected).unwrap(),
                message
            );
        }
    }

    #[test]
    fn server_messages_match_the_wire_contract_in_both_directions() {
        let id = device().device_id;
        let peer = json!({"deviceId":"raw peer value"});
        let cases = [
            (
                ServerMessage::Ready {
                    device_id: id.clone(),
                    features: vec!["device-kind".to_owned()],
                    peers: vec![peer.clone()],
                },
                json!({
                    "type":"ready",
                    "deviceId":id.as_str(),
                    "features":["device-kind"],
                    "peers":[peer]
                }),
            ),
            (
                ServerMessage::PeerOnline { peer: peer.clone() },
                json!({"type":"peer.online", "peer":peer}),
            ),
            (
                ServerMessage::PeerOffline {
                    device_id: id.clone(),
                },
                json!({"type":"peer.offline", "deviceId":id.as_str()}),
            ),
            (
                ServerMessage::Undeliverable {
                    device_id: id.clone(),
                },
                json!({"type":"undeliverable", "deviceId":id.as_str()}),
            ),
            (
                ServerMessage::Pong { sent_at: 12.5 },
                json!({"type":"pong", "sentAt":12.5}),
            ),
        ];

        for (message, expected) in cases {
            assert_eq!(serde_json::to_value(&message).unwrap(), expected);
            assert_eq!(
                serde_json::from_value::<ServerMessage>(expected).unwrap(),
                message
            );
        }

        let error_codes = [
            (ErrorCode::Unauthorized, "unauthorized"),
            (ErrorCode::InvalidMessage, "invalid_message"),
            (ErrorCode::RateLimited, "rate_limited"),
            (ErrorCode::Replaced, "replaced"),
            (ErrorCode::TooManyDevices, "too_many_devices"),
        ];
        for (code, wire_code) in error_codes {
            let message = ServerMessage::Error {
                code,
                message: "rejected".to_owned(),
            };
            let expected = json!({"type":"error", "code":wire_code, "message":"rejected"});
            assert_eq!(serde_json::to_value(&message).unwrap(), expected);
            assert_eq!(
                serde_json::from_value::<ServerMessage>(expected).unwrap(),
                message
            );
        }
    }

    #[test]
    fn unknown_message_types_and_error_codes_from_a_newer_relay_are_tolerated() {
        let unknown: ServerMessage =
            serde_json::from_value(json!({"type":"relay.notice", "text":"hi"})).unwrap();
        assert_eq!(unknown, ServerMessage::Unknown);
        let error: ServerMessage =
            serde_json::from_value(json!({"type":"error", "code":"maintenance", "message":"soon"}))
                .unwrap();
        assert!(matches!(
            error,
            ServerMessage::Error {
                code: ErrorCode::Unknown,
                ..
            }
        ));
    }

    #[test]
    fn one_bad_peer_does_not_reject_its_valid_siblings() {
        let id = device().device_id;
        let peers = vec![
            json!({"deviceId": "not a device id"}),
            json!({"deviceId": id.as_str(), "name": "valid sibling"}),
        ];
        let value = json!({"type":"ready", "deviceId":id, "peers":peers});
        let decoded = serde_json::from_value::<ServerMessage>(value).unwrap();
        let ServerMessage::Ready { peers, .. } = decoded else {
            panic!("expected ready message");
        };
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0]["deviceId"], "not a device id");
        assert_eq!(peers[1]["name"], "valid sibling");
    }
}
