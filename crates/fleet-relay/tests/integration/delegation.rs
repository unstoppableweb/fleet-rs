#![expect(
    clippy::unwrap_used,
    reason = "Security contract fixtures fail immediately when malformed."
)]

use fleet_relay::{
    Identity, PublicKey, b64,
    delegation::{self, DelegationClaim, FirstPartyClient},
};
use serde_json::{Value, json};

fn vector() -> Value {
    serde_json::from_str(include_str!("../fixtures/canopy/delegation.json")).unwrap()
}

#[test]
fn canopy_signing_bytes_and_fixed_seed_signature() {
    let vector = vector();
    let claim: DelegationClaim = serde_json::from_value(vector["delegation"].clone()).unwrap();
    let DelegationClaim::Valid(claim) = claim else {
        panic!("invalid vector")
    };
    let bytes = delegation::signing_bytes(&claim.session_public_key, claim.expires_at_ms, None);
    // This literal comes from Canopy's remote-control-contract.test.ts.
    let mut expected = b"canopy-hosted-delegation-v1\0\0\0\x20".to_vec();
    expected.extend_from_slice(&[0; 32]);
    expected.extend_from_slice(&[0, 0, 1, 0x8b, 0xcf, 0xe5, 0x68, 0]);
    assert_eq!(bytes, expected);
    let hex = vector["signingHex"].as_str().unwrap();
    let from_node: Vec<_> = hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    assert_eq!(bytes, from_node);
    // RFC 8410 PKCS#8 v1 header, followed by a public test seed.
    let mut pkcs8 = vec![
        0x30, 0x2e, 2, 1, 0, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 4, 0x22, 4, 0x20,
    ];
    pkcs8.extend_from_slice(&[7; 32]);
    let root = Identity::from_pkcs8(&pkcs8).unwrap();
    assert_eq!(*root.public_key(), claim.root_public_key);
    assert_eq!(root.sign(&bytes), claim.signature);
    assert!(delegation::verify_signature(&claim));
    let mut bad = claim;
    bad.signature[0] ^= 1;
    assert!(!delegation::verify_signature(&bad));
    bad = claim;
    bad.session_public_key = PublicKey::from_bytes([1; 32]);
    assert!(!delegation::verify_signature(&bad));
    bad = claim;
    bad.expires_at_ms += 1;
    assert!(!delegation::verify_signature(&bad));
}

#[test]
fn the_signed_v2_delegation_binds_the_client() {
    let mut wire = vector()["delegation"].clone();
    wire["firstPartyClient"] = json!("slack");
    let DelegationClaim::Valid(mut claim) = serde_json::from_value(wire.clone()).unwrap() else {
        panic!("expected a first-party claim")
    };
    assert_eq!(serde_json::to_value(claim).unwrap(), wire);
    assert!(!delegation::verify_signature(&claim));
    let mut bytes = b"canopy-hosted-delegation-v2\0\0\0\x20".to_vec();
    bytes.extend_from_slice(&[0; 32]);
    bytes.extend_from_slice(&[0, 0, 1, 0x8b, 0xcf, 0xe5, 0x68, 0]);
    bytes.extend_from_slice(b"\0\0\0\x05slack");
    let root = Identity::from_pkcs8(&Identity::generate_pkcs8().unwrap()).unwrap();
    claim.root_public_key = *root.public_key();
    claim.signature = root.sign(&bytes);
    assert!(delegation::verify_signature(&claim));
    claim.first_party_client = Some(FirstPartyClient::Discord);
    assert!(!delegation::verify_signature(&claim));
}

#[test]
fn rejects_every_malformed_present_claim() {
    let valid = vector()["delegation"].clone();
    let mut cases = vec![
        Value::Null,
        json!(false),
        json!(0),
        json!("claim"),
        json!([]),
        json!({}),
    ];
    for field in [
        "rootPublicKey",
        "sessionPublicKey",
        "signature",
        "expiresAt",
    ] {
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove(field);
        cases.push(missing);
        let mut null = valid.clone();
        null[field] = Value::Null;
        cases.push(null);
    }
    let mut extra = valid.clone();
    extra["extra"] = json!(true);
    cases.push(extra.clone());
    extra["firstPartyClient"] = json!("slack");
    cases.push(extra);
    for client in [json!("unknown"), Value::Null, json!({"slack": null})] {
        let mut malformed = valid.clone();
        malformed["firstPartyClient"] = client;
        cases.push(malformed);
    }
    for (field, length) in [
        ("rootPublicKey", 32),
        ("sessionPublicKey", 32),
        ("signature", 64),
    ] {
        let canonical = b64::encode(&vec![0; length]);
        for invalid in [
            json!(3),
            json!(""),
            json!(format!("{canonical}=")),
            json!(&canonical[1..]),
            json!(format!("{}B", &canonical[..canonical.len() - 1])),
            json!("+/"),
            json!(b64::encode(&vec![0; length + 1])),
        ] {
            let mut malformed = valid.clone();
            malformed[field] = invalid;
            cases.push(malformed);
        }
    }
    for invalid in [
        json!(0),
        json!(-1),
        json!(1.1),
        json!(9_007_199_254_740_992_u64),
        json!("1"),
        json!(true),
    ] {
        let mut malformed = valid.clone();
        malformed["expiresAt"] = invalid;
        cases.push(malformed);
    }
    for case in cases {
        assert_eq!(
            serde_json::from_value::<DelegationClaim>(case.clone()).unwrap(),
            DelegationClaim::Invalid,
            "{case}"
        );
    }
    // JS numbers may carry an integral value with decimal syntax.
    let mut valid_float = valid;
    valid_float["expiresAt"] = json!(1.0);
    assert!(matches!(
        serde_json::from_value::<DelegationClaim>(valid_float).unwrap(),
        DelegationClaim::Valid(_)
    ));
}
