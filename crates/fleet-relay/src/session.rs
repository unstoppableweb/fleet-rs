//! The host side of `session.hello` (wire spec §8.1, §8.2).

use crate::{
    codec::Value,
    device::{DeviceKind, Platform},
    rpc::{RemoteError, codes},
};

/// The hello method sent by controllers at the start of a control session.
pub const HELLO_METHOD: &str = "session.hello";
/// The event emitted when a remote session ends.
pub const ENDED_EVENT: &str = "session.ended";

/// Security features enforced and advertised by this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostFeatures {
    /// The host enforces controller-specific access profiles.
    pub controller_profiles: bool,
    /// The host verifies link-pairing proofs.
    pub pairing_proof: bool,
    /// The host enforces hosted-controller delegation.
    pub hosted_delegation: bool,
    /// The host serves the `pair.revoke` method.
    pub pair_revoke: bool,
}

/// Identity and protocol details returned by a host hello.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostInfo {
    /// The host's display name.
    pub name: String,
    /// The host's Canopy platform name.
    pub platform: Platform,
    /// The app version shown to controllers.
    pub app_version: String,
    /// The host's remote-control protocol version.
    pub protocol_version: u32,
    /// The security features enforced by this host.
    pub features: HostFeatures,
}

/// Whether a controller may use the host session after its hello.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compatibility {
    /// The controller can use this host's remote-control protocol.
    Compatible,
    /// The host answered successfully but must not serve control requests.
    Incompatible,
}

/// Negotiates a control session hello against the authenticated grant kind.
///
/// Invalid params return Canopy's `remote_protocol_mismatch` error. Version
/// mismatches that are well-formed return a successful host hello with
/// [`Compatibility::Incompatible`], so the controller can explain the update.
#[expect(
    clippy::float_cmp,
    reason = "protocol versions are validated as integral values and exact equality is the wire rule"
)]
pub fn negotiate(
    params: &Value,
    grant_kind: DeviceKind,
    host: &HostInfo,
) -> Result<(Value, Compatibility), RemoteError> {
    let parsed = parse_hello(params).ok_or_else(|| mismatch_error(host))?;
    if parsed
        .controller
        .is_some_and(|(kind, _)| kind != grant_kind)
    {
        return Err(RemoteError::new(
            codes::CONTROLLER_REFUSED,
            "The controller profile does not match this device.",
        ));
    }

    let compatibility = if parsed.protocol_version == f64::from(host.protocol_version) {
        Compatibility::Compatible
    } else if let Some((kind, min_version)) = parsed.controller {
        let features_supported = match kind {
            DeviceKind::Desktop => false,
            DeviceKind::Mobile | DeviceKind::Browser => {
                host.features.controller_profiles && host.features.pairing_proof
            }
            DeviceKind::Hosted => {
                host.features.controller_profiles && host.features.hosted_delegation
            }
        };
        if features_supported
            && min_version <= f64::from(host.protocol_version)
            && min_version <= parsed.protocol_version
        {
            Compatibility::Compatible
        } else {
            Compatibility::Incompatible
        }
    } else {
        Compatibility::Incompatible
    };

    Ok((hello_result(host), compatibility))
}

/// Answers a pairing-session hello after checking its schema, without
/// negotiating versions or checking a controller kind.
pub fn pairing_hello(params: &Value, host: &HostInfo) -> Result<Value, RemoteError> {
    parse_hello(params).ok_or_else(|| mismatch_error(host))?;
    Ok(hello_result(host))
}

/// Why the host ended a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    /// The peer disconnected or the session otherwise ended.
    Disconnected,
    /// The host revoked the peer's authorization.
    Revoked,
}

/// Builds the `session.ended` event payload.
pub fn ended(reason: EndReason) -> Value {
    let wire_reason = match reason {
        EndReason::Disconnected => "disconnected",
        EndReason::Revoked => "revoked",
    };
    Value::object([("reason", Value::String(wire_reason.to_owned()))])
}

struct ParsedHello {
    protocol_version: f64,
    controller: Option<(DeviceKind, f64)>,
}

fn parse_hello(params: &Value) -> Option<ParsedHello> {
    let version = params.get("version")?;
    let protocol_version = positive_integer(version.get("protocolVersion")?)?;
    let app_version = version.get("appVersion")?.as_str()?;
    if !valid_string_length(app_version, 1, 64) {
        return None;
    }

    let controller = match params.get("controller") {
        None | Some(Value::Undefined) => None,
        Some(value) => {
            let kind = match value.get("kind")?.as_str()? {
                "desktop" => DeviceKind::Desktop,
                "mobile" => DeviceKind::Mobile,
                "browser" => DeviceKind::Browser,
                "hosted" => DeviceKind::Hosted,
                _ => return None,
            };
            let min_version = positive_integer(value.get("minVersion")?)?;
            Some((kind, min_version))
        }
    };

    Some(ParsedHello {
        protocol_version,
        controller,
    })
}

fn positive_integer(value: &Value) -> Option<f64> {
    let number = value.as_f64()?;
    (number.is_finite() && number >= 1.0 && number.fract() == 0.0).then_some(number)
}

fn valid_string_length(value: &str, min: usize, max: usize) -> bool {
    let length = value.encode_utf16().count();
    (min..=max).contains(&length)
}

fn mismatch_error(host: &HostInfo) -> RemoteError {
    RemoteError::new(
        codes::PROTOCOL_MISMATCH,
        format!(
            "{} runs version {}, which this computer can't control. Update this computer to connect.",
            host.name, host.app_version
        ),
    )
}

fn hello_result(host: &HostInfo) -> Value {
    Value::object([
        ("name", Value::String(host.name.clone())),
        ("platform", Value::String(host.platform.as_str().to_owned())),
        ("appVersion", Value::String(host.app_version.clone())),
        (
            "version",
            Value::object([
                (
                    "protocolVersion",
                    Value::Number(f64::from(host.protocol_version)),
                ),
                ("appVersion", Value::String(host.app_version.clone())),
            ]),
        ),
        (
            "features",
            Value::object([
                (
                    "controllerProfiles",
                    Value::Bool(host.features.controller_profiles),
                ),
                ("pairingProof", Value::Bool(host.features.pairing_proof)),
                (
                    "hostedDelegation",
                    Value::Bool(host.features.hosted_delegation),
                ),
                ("pairRevoke", Value::Bool(host.features.pair_revoke)),
            ]),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host() -> HostInfo {
        HostInfo {
            name: "Desk".to_owned(),
            platform: Platform::Darwin,
            app_version: "4.2.0".to_owned(),
            protocol_version: 1018,
            features: HostFeatures {
                controller_profiles: true,
                pairing_proof: true,
                hosted_delegation: true,
                pair_revoke: true,
            },
        }
    }

    fn params(protocol: f64, controller: Option<(&str, f64)>) -> Value {
        let mut entries = vec![(
            "version",
            Value::object([
                ("protocolVersion", Value::Number(protocol)),
                ("appVersion", Value::String("controller".to_owned())),
            ]),
        )];
        if let Some((kind, min_version)) = controller {
            entries.push((
                "controller",
                Value::object([
                    ("kind", Value::String(kind.to_owned())),
                    ("minVersion", Value::Number(min_version)),
                ]),
            ));
        }
        Value::object(entries)
    }

    fn keys(value: &Value) -> Vec<&str> {
        match value {
            Value::Object(entries) => entries.iter().map(|(key, _)| key.as_str()).collect(),
            _ => Vec::new(),
        }
    }

    #[test]
    fn exact_and_mobile_two_hello_negotiation() {
        assert_eq!(
            negotiate(&params(1018.0, None), DeviceKind::Desktop, &host())
                .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Compatible)
        );
        assert_eq!(
            negotiate(&params(7.0, None), DeviceKind::Mobile, &host())
                .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Incompatible)
        );
        assert_eq!(
            negotiate(&params(1018.0, None), DeviceKind::Mobile, &host())
                .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Compatible)
        );
    }

    #[test]
    fn restricted_kind_requires_supported_features_and_versions() {
        assert_eq!(
            negotiate(
                &params(19.0, Some(("browser", 19.0))),
                DeviceKind::Browser,
                &host()
            )
            .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Compatible)
        );
        assert_eq!(
            negotiate(
                &params(18.0, Some(("browser", 19.0))),
                DeviceKind::Browser,
                &host()
            )
            .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Incompatible)
        );
        assert_eq!(
            negotiate(
                &params(19.0, Some(("browser", 1019.0))),
                DeviceKind::Browser,
                &host()
            )
            .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Incompatible)
        );
    }

    #[test]
    fn desktop_profile_never_relaxes_exact_equality() {
        let host = host();
        let version = f64::from(host.protocol_version);
        for (peer, expected) in [
            (version, Compatibility::Compatible),
            (version - 1.0, Compatibility::Incompatible),
            (version + 1.0, Compatibility::Incompatible),
        ] {
            assert_eq!(
                negotiate(
                    &params(peer, Some(("desktop", 1.0))),
                    DeviceKind::Desktop,
                    &host
                )
                .map(|(_, state)| state),
                Ok(expected),
                "ordinary desktop requires exact equality"
            );
        }
    }

    #[test]
    fn restricted_profiles_require_their_own_security_features() {
        for kind in [DeviceKind::Hosted, DeviceKind::Browser] {
            let mut host = host();
            let floor = f64::from(host.protocol_version);
            let hello = params(floor + 1.0, Some((kind.as_str(), floor)));
            let decision = |host: &HostInfo| negotiate(&hello, kind, host).map(|(_, state)| state);
            assert_eq!(decision(&host), Ok(Compatibility::Compatible));
            host.features.controller_profiles = false;
            assert_eq!(
                decision(&host),
                Ok(Compatibility::Incompatible),
                "missing controller profiles"
            );
            host.features.controller_profiles = true;
            if kind == DeviceKind::Hosted {
                host.features.hosted_delegation = false;
            } else {
                host.features.pairing_proof = false;
            }
            assert_eq!(
                decision(&host),
                Ok(Compatibility::Incompatible),
                "missing security feature for {kind:?}"
            );
        }
    }

    #[test]
    fn desktop_without_controller_is_incompatible_when_versions_differ() {
        assert_eq!(
            negotiate(&params(17.0, None), DeviceKind::Desktop, &host())
                .map(|(_, compatibility)| compatibility),
            Ok(Compatibility::Incompatible)
        );
    }

    #[test]
    fn kind_binding_and_schema_errors_match_canopy() {
        assert_eq!(
            negotiate(
                &params(1018.0, Some(("browser", 19.0))),
                DeviceKind::Mobile,
                &host()
            )
            .map(|_| ()),
            Err(RemoteError::new(
                codes::CONTROLLER_REFUSED,
                "The controller profile does not match this device."
            ))
        );
        let invalid = Value::object([("version", Value::Null)]);
        assert_eq!(
            negotiate(&invalid, DeviceKind::Desktop, &host()).map(|_| ()),
            Err(RemoteError::new(
                codes::PROTOCOL_MISMATCH,
                "Desk runs version 4.2.0, which this computer can't control. Update this computer to connect."
            ))
        );
    }

    #[test]
    fn hello_features_and_pairing_answer_keep_wire_order() {
        let (answer, _) =
            negotiate(&params(1018.0, None), DeviceKind::Desktop, &host()).expect("valid hello");
        assert_eq!(
            keys(&answer),
            ["name", "platform", "appVersion", "version", "features"]
        );
        let features = answer.get("features").expect("features");
        assert_eq!(
            keys(features),
            [
                "controllerProfiles",
                "pairingProof",
                "hostedDelegation",
                "pairRevoke"
            ]
        );
        assert_eq!(features.get("controllerProfiles"), Some(&Value::Bool(true)));
        assert_eq!(features.get("pairingProof"), Some(&Value::Bool(true)));
        assert_eq!(features.get("hostedDelegation"), Some(&Value::Bool(true)));
        assert_eq!(features.get("pairRevoke"), Some(&Value::Bool(true)));
        assert_eq!(
            pairing_hello(&params(1.0, Some(("hosted", 1.0))), &host()),
            Ok(answer)
        );
    }
}
