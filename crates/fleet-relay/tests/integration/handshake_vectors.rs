//! Cross-check fixed Canopy identity, pairing, handshake and channel vectors.

#![expect(
    clippy::expect_used,
    reason = "Fixture helpers fail immediately when checked-in synthetic vectors are malformed."
)]

use fleet_relay::{
    b64, channel,
    device::DeviceId,
    envelope::{self, EnvelopeType, HEADER_BYTES, SessionId},
    handshake::{self, Purpose, Role, TranscriptInputs},
    identity::Identity,
    pairing::{self, PairingSecret},
};
use serde_json::Value;

fn fixture(source: &str) -> Value {
    serde_json::from_str(source).expect("checked-in Canopy fixture is valid JSON")
}

fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("fixture field {key} must be a string"))
}

fn decode_hex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0, "hex has an odd length");
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|chunk| {
            let pair = std::str::from_utf8(chunk).expect("hex digits are ASCII");
            u8::from_str_radix(pair, 16).expect("hex fixture contains only hex digits")
        })
        .collect()
}

fn array<const N: usize>(value: &[u8]) -> [u8; N] {
    value
        .try_into()
        .unwrap_or_else(|_| panic!("fixture byte string must be {N} bytes"))
}

fn identity_from(value: &Value) -> Identity {
    Identity::from_pkcs8(&decode_hex(string(value, "pkcs8Hex")))
        .expect("Canopy fixture PKCS#8 identity is valid")
}

#[test]
fn identity_known_answer_matches_canopy() {
    let vector = fixture(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/canopy/identity.json"
    )));
    let identity = Identity::from_pkcs8(&decode_hex(string(&vector, "pkcs8Hex")))
        .expect("Canopy fixture PKCS#8 identity is valid");

    assert_eq!(
        identity.public_key().to_base64url(),
        string(&vector, "publicKey")
    );
    assert_eq!(identity.device_id().as_str(), string(&vector, "deviceId"));
}

#[test]
fn pairing_links_fragments_and_proofs_match_canopy() {
    let vector = fixture(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/canopy/pairing.json"
    )));
    let proof_vector = &vector["proof"];
    let secret_bytes = decode_hex(string(proof_vector, "secretHex"));
    let secret = PairingSecret::from_bytes(&secret_bytes).expect("32-byte pairing secret");
    let transcript = array::<32>(&decode_hex(string(proof_vector, "transcriptSha256Hex")));
    let known_proof = string(proof_vector, "expected");

    assert_eq!(pairing::proof(&secret, &transcript), known_proof);
    assert!(pairing::verify_proof(&secret, &transcript, known_proof));

    let fragment_vector = &vector["fragment"];
    let parsed = pairing::parse_pairing_fragment(string(fragment_vector, "valid"))
        .expect("Canopy pairing fragment parses");
    assert_eq!(
        parsed.device_id.as_str(),
        string(fragment_vector, "deviceId")
    );
    assert_eq!(
        parsed.secret.to_base64url(),
        string(fragment_vector, "secret")
    );
    for invalid in fragment_vector["invalid"]
        .as_array()
        .expect("invalid fragments")
    {
        assert!(
            pairing::parse_pairing_fragment(string(invalid, "value")).is_err(),
            "fragment should be rejected: {}",
            string(invalid, "value")
        );
    }

    let links = &vector["links"];
    let device_id = DeviceId::parse(string(links, "deviceId")).expect("fixture device id");
    let link_secret = PairingSecret::from_bytes(
        &b64::decode_canonical::<32>(string(links, "secret")).expect("canonical secret"),
    )
    .expect("32-byte pairing secret");
    for case in links["validOrigins"]
        .as_array()
        .expect("valid link origins")
    {
        assert_eq!(
            pairing::link(string(case, "origin"), &device_id, &link_secret)
                .expect("allowed pairing origin"),
            string(case, "expected"),
            "origin: {}",
            string(case, "origin")
        );
    }
    for case in links["invalidOrigins"]
        .as_array()
        .expect("invalid link origins")
    {
        assert!(
            pairing::link(string(case, "origin"), &device_id, &link_secret).is_err(),
            "origin should be rejected: {}",
            string(case, "origin")
        );
    }
}

#[test]
fn strict_and_lenient_base64url_match_canopy_contracts() {
    let vector = fixture(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/canopy/base64url.json"
    )));
    for case in vector["canonical"].as_array().expect("canonical cases") {
        let encoded = string(case, "value");
        let expected = case
            .get("expectedHex")
            .and_then(Value::as_str)
            .map(decode_hex);
        let actual = match case["byteLength"].as_u64().expect("byte length") {
            16 => b64::decode_canonical::<16>(encoded).map(|bytes| bytes.to_vec()),
            32 => b64::decode_canonical::<32>(encoded).map(|bytes| bytes.to_vec()),
            length => panic!("unsupported canonical vector length {length}"),
        };
        assert_eq!(actual, expected, "canonical input: {encoded:?}");
    }

    for case in vector["lenient"].as_array().expect("lenient cases") {
        let expected = case
            .get("expectedHex")
            .and_then(Value::as_str)
            .map(decode_hex);
        assert_eq!(
            b64::decode_lenient(string(case, "value")),
            expected,
            "lenient input: {:?}",
            string(case, "value")
        );
    }
}

#[test]
fn handshake_transcript_signatures_keys_and_channel_frames_match_canopy() {
    let vector = fixture(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/canopy/handshake.json"
    )));

    for (name, purpose) in [("control", Purpose::Control), ("pair", Purpose::Pair)] {
        let value = &vector["vectors"][name];
        let hello1: Value = serde_json::from_str(string(&value["helloBodies"], "hello1"))
            .expect("Canopy hello1 JSON body");
        let hello2: Value = serde_json::from_str(string(&value["helloBodies"], "hello2"))
            .expect("Canopy hello2 JSON body");
        let hello3: Value = serde_json::from_str(string(&value["helloBodies"], "hello3"))
            .expect("Canopy hello3 JSON body");
        let hello4: Value = serde_json::from_str(string(&value["helloBodies"], "hello4"))
            .expect("Canopy hello4 JSON body");

        let session_id = SessionId(array::<16>(&decode_hex(string(&value["sessionId"], "hex"))));
        let initiator_identity = identity_from(&value["identities"]["initiator"]);
        let responder_identity = identity_from(&value["identities"]["responder"]);
        assert_eq!(
            initiator_identity.public_key().to_base64url(),
            string(&value["identities"]["initiator"], "publicKey")
        );
        assert_eq!(
            initiator_identity.device_id().as_str(),
            string(&value["identities"]["initiator"], "deviceId")
        );
        assert_eq!(
            responder_identity.public_key().to_base64url(),
            string(&value["identities"]["responder"], "publicKey")
        );
        assert_eq!(
            responder_identity.device_id().as_str(),
            string(&value["identities"]["responder"], "deviceId")
        );

        let initiator_key = b64::decode_canonical::<32>(string(&hello1, "initiatorKey"))
            .expect("canonical initiator identity key");
        let responder_key = b64::decode_canonical::<32>(string(&hello2, "responderKey"))
            .expect("canonical responder identity key");
        let commitment = b64::decode_canonical::<32>(string(&hello1, "commitment"))
            .expect("canonical hello1 commitment");
        let initiator_ephemeral = b64::decode_canonical::<32>(string(&hello3, "ephemeral"))
            .expect("canonical initiator ephemeral key");
        let initiator_nonce = b64::decode_canonical::<32>(string(&hello3, "nonce"))
            .expect("canonical initiator nonce");
        let responder_ephemeral = b64::decode_canonical::<32>(string(&hello2, "ephemeral"))
            .expect("canonical responder ephemeral key");
        let responder_nonce = b64::decode_canonical::<32>(string(&hello2, "nonce"))
            .expect("canonical responder nonce");

        assert_eq!(
            b64::encode(&handshake::commitment(
                &initiator_ephemeral,
                &initiator_nonce
            )),
            string(&hello1, "commitment"),
            "{name} commitment"
        );
        let transcript = handshake::transcript(&TranscriptInputs {
            purpose,
            session_id: &session_id,
            initiator_key: &initiator_key,
            responder_key: &responder_key,
            commitment: &commitment,
            initiator_ephemeral: &initiator_ephemeral,
            initiator_nonce: &initiator_nonce,
            responder_ephemeral: &responder_ephemeral,
            responder_nonce: &responder_nonce,
        });
        assert_eq!(
            transcript.as_slice(),
            decode_hex(string(&value["transcript"], "hex")),
            "{name} transcript"
        );

        let shared = array::<32>(&decode_hex(string(value, "sharedSecretHex")));
        let keys = handshake::derive_keys(&shared, &transcript).expect("fixture shared secret");
        assert_eq!(
            keys.initiator_to_responder.as_slice(),
            decode_hex(string(&value["trafficKeys"], "initiatorToResponderHex")),
            "{name} initiator-to-responder key"
        );
        assert_eq!(
            keys.responder_to_initiator.as_slice(),
            decode_hex(string(&value["trafficKeys"], "responderToInitiatorHex")),
            "{name} responder-to-initiator key"
        );
        assert_eq!(keys.sas, string(value, "sas"), "{name} SAS");

        let initiator_input = handshake::signing_input(Role::Initiator, &transcript);
        let responder_input = handshake::signing_input(Role::Responder, &transcript);
        let initiator_signature = initiator_identity.sign(&initiator_input);
        let responder_signature = responder_identity.sign(&responder_input);
        assert_eq!(
            b64::encode(&initiator_signature),
            string(&value["signatures"], "initiator"),
            "{name} initiator signature"
        );
        assert_eq!(
            b64::encode(&responder_signature),
            string(&value["signatures"], "responder"),
            "{name} responder signature"
        );
        assert_eq!(
            string(&hello3, "signature"),
            string(&value["signatures"], "initiator")
        );
        assert_eq!(
            string(&hello4, "signature"),
            string(&value["signatures"], "responder")
        );
        assert!(
            initiator_identity.public_key().verify(
                &initiator_input,
                &b64::decode_canonical::<64>(string(&hello3, "signature"))
                    .expect("initiator signature")
            )
        );
        assert!(
            responder_identity.public_key().verify(
                &responder_input,
                &b64::decode_canonical::<64>(string(&hello4, "signature"))
                    .expect("responder signature")
            )
        );

        let (mut initiator_sealer, mut initiator_opener) =
            channel::pair(&keys, Role::Initiator, &session_id).expect("initiator channel keys");
        let (mut responder_sealer, mut responder_opener) =
            channel::pair(&keys, Role::Responder, &session_id).expect("responder channel keys");
        for (field, sealer, opener) in [
            (
                "initiatorToResponder",
                &mut initiator_sealer,
                &mut responder_opener,
            ),
            (
                "responderToInitiator",
                &mut responder_sealer,
                &mut initiator_opener,
            ),
        ] {
            for (expected_counter, frame) in value["frames"][field]
                .as_array()
                .expect("direction frames")
                .iter()
                .enumerate()
            {
                assert_eq!(
                    frame["counter"].as_u64(),
                    Some(expected_counter as u64),
                    "{name} {field} counter"
                );
                let plaintext = decode_hex(string(frame, "plaintextHex"));
                let expected_envelope = decode_hex(string(frame, "envelopeHex"));
                let sealed = sealer.seal(&plaintext).expect("seal Canopy plaintext");
                assert_eq!(sealed, expected_envelope, "{name} {field} exact envelope");
                let decoded =
                    envelope::decode(&expected_envelope).expect("Canopy frame is a valid envelope");
                assert_eq!(decoded.kind, EnvelopeType::Data);
                assert_eq!(decoded.session_id, session_id);
                assert_eq!(decoded.body.len(), expected_envelope.len() - HEADER_BYTES);
                assert!(decoded.body.len() >= channel::OVERHEAD_BYTES);
                assert_eq!(
                    opener.open(decoded.body).expect("open Canopy frame"),
                    plaintext
                );
            }
        }
    }

    let abort = &vector["abort"];
    let abort_session = SessionId(array::<16>(&decode_hex(string(
        &vector["fixedInputs"],
        "sessionIdHex",
    ))));
    assert_eq!(
        envelope::abort(&abort_session, string(abort, "message")),
        decode_hex(string(abort, "envelopeHex")),
        "Canopy abort envelope bytes"
    );
}
