//! Round-trip, golden, and semantic tests for the typed messages.
#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] fns may unwrap"
)]

use crate::common;

use bytes::BytesMut;
use common::*;
use data_encoding::HEXLOWER;
use fleet_core::event::{Delta, EventKind, Item, ItemBody, Role};
use fleet_core::{Change, SessionId};
use fleet_protocol::*;
use pretty_assertions::assert_eq;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio_util::codec::{Decoder, Encoder};

const CODECS: [Codec; 2] = [Codec::Json, Codec::MessagePack];

#[test]
fn extension_refusal_is_compatible_in_both_directions() {
    use fleet_protocol::response::ExtensionOutcome;
    use serde_json::json;

    #[derive(Deserialize, Serialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum Legacy {
        Refused,
    }

    for codec in CODECS {
        let old = Frame::encode_message(codec, &Legacy::Refused).unwrap();
        let generic = old.decode_message::<ExtensionOutcome>().unwrap();
        assert_eq!(
            generic.error_note(),
            Some((4, "Extension tool call refused."))
        );
        assert_eq!(
            serde_json::to_value(generic).unwrap(),
            json!({"kind":"refused"})
        );
        let flagged = json!({"kind":"refused","outside_input":true});
        let explained: ExtensionOutcome = serde_json::from_value(flagged.clone()).unwrap();
        assert!(
            explained
                .error_note()
                .is_some_and(|(code, text)| code == 4 && text.contains("outside input"))
        );
        let new = Frame::encode_message(codec, &explained).unwrap();
        let Legacy::Refused = new.decode_message().unwrap();
        assert_eq!(new.decode_message::<serde_json::Value>().unwrap(), flagged);
    }
}

#[test]
fn run_extension_rejects_bad_arguments_without_echoing_them() {
    use serde_json::json;
    for codec in CODECS {
        for arguments in [json!([]), json!(null), json!("private-value")] {
            let raw = json!({"method":"run_extension","params":{"action":{
                "kind":"call","extension":"notes","tool":"add","arguments":arguments
            }}});
            let frame = Frame::encode_message(codec, &raw).unwrap();
            let error = frame.decode_message::<RequestBody>().unwrap_err();
            assert!(error.to_string().contains("invalid extension payload"));
            assert!(!error.to_string().contains("private-value"));
        }
        let raw = json!({"type":"extension_outcome","data":{"kind":"private-value"}});
        let frame = Frame::encode_message(codec, &raw).unwrap();
        let error = frame.decode_message::<ResponseBody>().unwrap_err();
        assert!(error.to_string().contains("invalid extension payload"));
        assert!(!error.to_string().contains("private-value"));

        let malformed = json!({"type":"request","data":{"id":41,"body":{
            "method":"run_extension","params":{"action":{"kind":"private-action"}}
        }}});
        let frame = Frame::encode_message(codec, &malformed).unwrap();
        let failure = failure_of(ServerCodec::new(codec), codec, &frame.payload);
        assert!(!failure.detail.contains("private-action"));
        let response = failure.error_response().unwrap();
        assert_eq!(response.id, 41);
        let error = response.result.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(error.message.contains("invalid extension payload"));
        assert!(!error.message.contains("private-action"));
    }
}

#[test]
fn run_extension_frames_hide_payloads() {
    use serde_json::json;
    for action in [
        json!({"kind":"list"}),
        json!({"kind":"tools","extension":"private-id"}),
        json!({"kind":"panel","extension":"private-id","tab":"private-tab"}),
        json!({"kind":"press","extension":"private-id","tab":"private-tab","handle":7,"version":"private-version"}),
        json!({"kind":"call","extension":"private-id","tool":"private-name","arguments":{"data":"private-value"}}),
    ] {
        let raw = json!({"type":"request","data":{"id":7,"body":{"method":"run_extension",
            "params":{"session":session_id(),"action":action}}}});
        let message: ClientMessage = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(serde_json::to_value(&message).unwrap(), raw);
        assert!(!format!("{message:?}").contains("private-"));
        round_trip(&message);
    }
    for outcome in [
        json!({"kind":"extensions","extensions":["private-id"],"temporary":true}),
        json!({"kind":"panel","version":"private-version","tab":"main",
            "tabs":[{"id":"main","title":"private-title"}],
            "nodes":[{"id":1,"parent":null,"key":null,"element":{"Text":"private-text"}}]}),
        json!({"kind":"tools","tools":[{"name":"private-name","description":"private-text","input_schema":{"type":"object"}}],"temporary":true}),
        json!({"kind":"result","text":"private-result","is_error":true,"temporary":true}),
        json!({"kind":"invalid_input"}),
        json!({"kind":"state_unreadable"}),
        json!({"kind":"state_too_large"}),
        json!({"kind":"state_not_saved"}),
        json!({"kind":"pressed"}),
        json!({"kind":"panel_changed"}),
        json!({"kind":"result","text":"private-result","is_error":false,"temporary":false}),
        json!({"kind":"unavailable"}),
        json!({"kind":"busy"}),
        json!({"kind":"session_busy"}),
        json!({"kind":"earlier_worker"}),
        json!({"kind":"start_failed"}),
        json!({"kind":"component_refused"}),
        json!({"kind":"refused"}),
        json!({"kind":"missing_session"}),
        json!({"kind":"session_override"}),
        json!({"kind":"unknown"}),
        json!({"kind":"reply_busy"}),
        json!({"kind":"not_released"}),
    ] {
        let raw = json!({"type":"response","data":{"id":7,"result":{"ok":{
            "type":"extension_outcome","data":outcome}}}});
        let message: ServerMessage = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(serde_json::to_value(&message).unwrap(), raw);
        assert!(!format!("{message:?}").contains("private-"));
        round_trip(&message);
    }
}

fn round_trip<T>(value: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    for codec in CODECS {
        let frame = Frame::encode_message(codec, value).unwrap();
        let back: T = frame.decode_message().unwrap();
        assert_eq!(&back, value, "{codec:?}");

        // The direct-to-buffer encoder must agree with the Vec-based one.
        let mut buf = BytesMut::new();
        encode_message_into(&mut buf, codec, value, MAX_FRAME_LEN).unwrap();
        let mut frames = FrameCodec::new();
        let decoded = frames.decode(&mut buf).unwrap().unwrap();
        assert!(buf.is_empty());
        assert_eq!(decoded, frame, "{codec:?}");
    }
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap()
}

#[test]
fn background_job_result_round_trips_privately() {
    let list = r#"{"kind":"list"}"#;
    assert_eq!(
        json(&serde_json::from_str::<request::BackgroundAction>(list).unwrap()),
        list
    );
    let rows = r#"{"type":"background_jobs","data":[{"id":"job","status":"running"}]}"#;
    assert_eq!(
        json(&serde_json::from_str::<ResponseBody>(rows).unwrap()),
        rows
    );
    let command = request::BackgroundCommand::Start {
        argv: vec!["make".into()],
        cwd: "/work".into(),
        path: Some("/custom/bin".into()),
        timeout: None,
    };
    round_trip(&command);
    let mut wire = serde_json::to_value(&command).unwrap();
    assert_eq!(wire["start"]["path"], "/custom/bin");
    assert!(wire["start"].get("env").is_none());
    wire["start"]["env"] = serde_json::json!([["EXTRA", "unexpected"]]);
    assert!(serde_json::from_value::<request::BackgroundCommand>(wire).is_err());
    assert!(!format!("{command:?}").contains("custom"));
    assert_eq!(json(&response::JobStatus::Stopped), r#""stopped""#);
    let unconfirmed = response::JobStatus::ReapUnconfirmed;
    assert_eq!(json(&unconfirmed), r#""reap_unconfirmed""#);
    assert_eq!(unconfirmed.to_string(), "end not known");
    round_trip(&RequestBody::BackgroundJob {
        session: session_id(),
        action: request::BackgroundAction::Get { id: "job".into() },
    });
    let result = ResponseBody::BackgroundJob(response::BackgroundJob {
        id: "job".into(),
        status: response::JobStatus::Exited(7),
        stdout: "private-tail".into(),
        stderr: String::new(),
        stdout_cut: true,
        stderr_cut: false,
    });
    round_trip(&result);
    assert!(!format!("{result:?}").contains("private-tail"));
}

#[test]
fn acp_select_present() {
    let raw = serde_json::json!({"harness":{"kind":"acp"},"select":{"id":"other","value":"tiny"}});
    let params: request::CreateSession = serde_json::from_value(raw.clone()).unwrap();
    for wire in across::<_, serde_json::Value>(&params) {
        assert_eq!(wire["select"], raw["select"]);
    }
    let old = serde_json::to_value(session()).unwrap();
    let mut row: fleet_core::model::Session = serde_json::from_value(old).unwrap();
    assert!(row.select.is_none());
    row.select = params.select;
    round_trip(&ResponseBody::Session(row));
}

#[test]
fn session_labels_round_trip_and_default() {
    #[derive(Deserialize)]
    struct OldSession {
        id: SessionId,
        title: String,
    }

    let saved = session();
    let mut old = serde_json::to_value(&saved).unwrap();
    old.as_object_mut().unwrap().remove("labels");
    let unlabeled: fleet_core::model::Session = serde_json::from_value(old).unwrap();
    assert_eq!(
        serde_json::to_value(unlabeled).unwrap()["labels"],
        serde_json::json!({})
    );

    let labels = serde_json::json!({"task": "org/repo#12", "role": "builder", "phase": "a:b", "group": "A_1.2-rc"});
    let mut raw = serde_json::to_value(&saved).unwrap();
    raw["labels"] = labels.clone();
    let labeled: fleet_core::model::Session = serde_json::from_value(raw).unwrap();
    assert_eq!(serde_json::to_value(&labeled).unwrap()["labels"], labels);
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &labeled).unwrap();
        let legacy: OldSession = frame.decode_message().unwrap();
        assert_eq!(legacy.id, saved.id);
        assert_eq!(legacy.title, saved.title.as_str());
    }
    let request: request::CreateSession = serde_json::from_value(serde_json::json!({
        "harness": {"kind": "claude"}, "labels": labels,
    }))
    .unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap()["labels"], labels);
    round_trip(&RequestBody::CreateSession(request));
}

#[test]
fn legacy_create_choices_decode_in_both_codecs() {
    for raw in [
        serde_json::json!({"harness":{"kind":"claude"}}),
        serde_json::json!({"harness":{"kind":"acp"},"select":{"id":"other","value":"tiny"}}),
    ] {
        for request in across::<_, request::CreateSession>(&raw) {
            assert_eq!(serde_json::to_value(request).unwrap(), raw);
        }
    }
}

#[test]
fn null_harness_choices_are_absent_in_requests_and_rows() {
    use fleet_core::model::Session;
    use serde_json::json;

    for (select, disable) in [
        (json!(null), json!(null)),
        (json!({"id":"other","value":"tiny"}), json!(null)),
        (json!(null), json!(false)),
        (json!(null), json!(true)),
    ] {
        let mut request = json!({"harness":{"kind":"codex"}});
        let mut row = serde_json::to_value(session()).unwrap();
        for raw in [&mut request, &mut row] {
            raw["select"] = select.clone();
            raw["disable_native_subagents"] = disable.clone();
        }
        let requests = across::<_, request::CreateSession>(&request);
        let rows = across::<_, Session>(&row);
        for raw in [&mut request, &mut row] {
            raw.as_object_mut()
                .unwrap()
                .retain(|_, value| !value.is_null());
        }
        for decoded in requests {
            assert_eq!(serde_json::to_value(decoded).unwrap(), request);
        }
        for decoded in rows {
            assert_eq!(serde_json::to_value(decoded).unwrap(), row);
        }
    }
}

#[test]
fn conflicting_or_malformed_harness_choices_are_rejected() {
    use serde_json::json;
    for (mut raw, message) in [
        (
            json!({"select":{"id":"other","value":"tiny"},"disable_native_subagents":false}),
            "mutually exclusive",
        ),
        (json!({"select":42}), "select"),
        (
            json!({"disable_native_subagents":"false"}),
            "disable_native_subagents",
        ),
    ] {
        let mut row = serde_json::to_value(session()).unwrap();
        row.as_object_mut()
            .unwrap()
            .extend(raw.as_object().unwrap().clone());
        let error = serde_json::from_value::<fleet_core::model::Session>(row).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        raw["harness"] = json!({"kind":"codex"});
        for codec in CODECS {
            let frame = Frame::encode_message(codec, &raw).unwrap();
            let error = frame
                .decode_message::<request::CreateSession>()
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}

#[test]
fn native_subagent_override_distinguishes_omission_from_false() {
    for choice in [None, Some(false), Some(true)] {
        let mut raw = serde_json::json!({"harness": {"kind": "codex"}});
        if let Some(value) = choice {
            raw["disable_native_subagents"] = value.into();
        }
        let request: request::CreateSession = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), raw);
        round_trip(&RequestBody::CreateSession(request));
    }
}

#[test]
fn session_labels_reject_invalid_maps() {
    use serde_json::json;

    let big = "a".repeat(129);
    let cases = [
        (json!({"name": "valid"}), "key"),
        (json!({"task": ""}), "value"),
        (json!({"task": "a b"}), "value"),
        (json!({"task": "é"}), "value"),
        (json!({"task": big}), "value"),
        (
            json!({"task": "a", "role": "b", "phase": "c", "group": "d", "extra": "e"}),
            "four",
        ),
        (
            json!({"task": "a".repeat(128), "role": "b".repeat(128), "phase": "c".repeat(128), "group": big}),
            "512",
        ),
    ];
    for (labels, reason) in cases {
        let raw = json!({"harness": {"kind": "claude"}, "labels": labels});
        let error = serde_json::from_value::<request::CreateSession>(raw).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
    let duplicate = r#"{"harness":{"kind":"claude"},"labels":{"task":"one","task":"two"}}"#;
    let error = serde_json::from_str::<request::CreateSession>(duplicate).unwrap_err();
    assert!(error.to_string().contains("duplicate"), "{error}");

    let maximum = "a".repeat(128);
    let request: request::CreateSession = serde_json::from_value(json!({
        "harness": {"kind": "claude"},
        "labels": {"task": maximum, "role": maximum, "phase": maximum, "group": maximum},
    }))
    .unwrap();
    round_trip(&RequestBody::CreateSession(request));
}

mod legacy_plugin_layout {
    use super::{CODECS, Frame, marketplace_preview, plugin_entry, round_trip};
    use compact_str::CompactString;
    use fleet_core::Timestamp;
    use fleet_core::plugins::{
        CatalogEffect, PluginEntry, PluginInventory, PluginPreview, PluginSource,
    };
    use pretty_assertions::assert_eq;
    use serde::{Deserialize, Serialize};
    use serde_json::Value;

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum LegacyLayoutKind {
        Claude,
        Codex,
        Source,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct LegacyEntry {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        builtin: bool,
        name: CompactString,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        source: PluginSource,
        root: String,
        layouts: Vec<LegacyLayoutKind>,
        inventory: PluginInventory,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        warnings: Vec<String>,
        added_at: Timestamp,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct LegacyPreview {
        name: CompactString,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        source: PluginSource,
        layouts: Vec<LegacyLayoutKind>,
        inventory: PluginInventory,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        warnings: Vec<String>,
        effect: CatalogEffect,
    }

    #[test]
    fn entry_survives_an_old_client_edit() {
        let mut entry = plugin_entry();
        entry.layouts.clear();
        entry.agy_layout = true;
        let decoded = CODECS.map(|codec| {
            Frame::encode_message(codec, &entry)
                .unwrap()
                .decode_message::<LegacyEntry>()
        });
        assert!(decoded.iter().all(Result::is_ok), "{decoded:?}");
        round_trip(&entry);
        for (codec, old) in CODECS.into_iter().zip(decoded) {
            let mut old = old.unwrap();
            assert!(old.layouts.is_empty(), "{codec:?}");
            old.description = Some("Edited by the old client".into());
            let frame = Frame::encode_message(codec, &old).unwrap();
            let edited: PluginEntry = frame.decode_message().unwrap();
            let mut expected = entry.clone();
            expected.description = old.description;
            expected.agy_layout = false;
            assert_eq!(edited, expected, "{codec:?}");
            let fields: Value = Frame::encode_message(codec, &edited)
                .unwrap()
                .decode_message()
                .unwrap();
            assert!(fields.get("agy_layout").is_none(), "{codec:?}");
        }
    }

    #[test]
    fn preview_survives_an_old_client_edit() {
        let mut preview = marketplace_preview().plugins.remove(0);
        preview.layouts.clear();
        preview.agy_layout = true;
        let decoded = CODECS.map(|codec| {
            Frame::encode_message(codec, &preview)
                .unwrap()
                .decode_message::<LegacyPreview>()
        });
        assert!(decoded.iter().all(Result::is_ok), "{decoded:?}");
        round_trip(&preview);
        for (codec, old) in CODECS.into_iter().zip(decoded) {
            let mut old = old.unwrap();
            assert!(old.layouts.is_empty(), "{codec:?}");
            old.description = Some("Edited by the old client".into());
            let frame = Frame::encode_message(codec, &old).unwrap();
            let edited: PluginPreview = frame.decode_message().unwrap();
            let mut expected = preview.clone();
            expected.description = old.description;
            expected.agy_layout = false;
            assert_eq!(edited, expected, "{codec:?}");
            let fields: Value = Frame::encode_message(codec, &edited)
                .unwrap()
                .decode_message()
                .unwrap();
            assert!(fields.get("agy_layout").is_none(), "{codec:?}");
        }
    }
}

/// A session detail read by a client from before the turns' user items, and
/// written by a daemon from before them, in both codecs and through a frame.
mod legacy_session_detail {
    use super::{CODECS, Frame, all_responses, round_trip, session_id, turn_id};
    use fleet_core::TurnId;
    use fleet_core::capabilities::Capabilities;
    use fleet_core::event::ApprovalRequest;
    use fleet_core::model::Session;
    use fleet_core::plugins::SessionPluginsInfo;
    use fleet_protocol::ResponseBody;
    use fleet_protocol::response::{DispatchRepairResult, SessionDetail};
    use pretty_assertions::assert_eq;
    use serde::{Deserialize, Serialize};

    /// `SessionDetail` as it was before `last_turn_user_item` and
    /// `running_turn_user_item`.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct LegacyDetail {
        session: Session,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pending_approvals: Vec<ApprovalRequest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        capabilities: Option<Capabilities>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plugins: Option<SessionPluginsInfo>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        stale_legacy_owner: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fork_commit_unconfirmed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_blocked: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_unconfirmed: Option<TurnId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_repair: Option<DispatchRepairResult>,
    }

    /// The sample detail with every legacy field set to a value that is not
    /// its default, so a codec that drops a known field fails the tests.
    fn detail() -> Option<SessionDetail> {
        let mut detail = all_responses()
            .into_iter()
            .find_map(|response| match response {
                ResponseBody::SessionDetail(detail) => Some(*detail),
                _ => None,
            })?;
        detail.stale_legacy_owner = true;
        detail.fork_commit_unconfirmed = true;
        detail.dispatch_blocked = Some("checking a checkpoint".into());
        detail.dispatch_unconfirmed = Some(turn_id());
        detail.dispatch_repair = Some(DispatchRepairResult {
            session: session_id(),
            turn: turn_id(),
            at: fleet_core::Timestamp(1_700_000_000_000),
            state: "repaired".into(),
            parked: true,
            fenced: true,
        });
        Some(detail)
    }

    /// `SessionDetail` right before `last_turn_hosted_message_id` and
    /// `running_turn_hosted_message_id`.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct PreHostedDetail {
        session: Session,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pending_approvals: Vec<ApprovalRequest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        capabilities: Option<Capabilities>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plugins: Option<SessionPluginsInfo>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        stale_legacy_owner: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fork_commit_unconfirmed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_blocked: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_unconfirmed: Option<TurnId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_repair: Option<DispatchRepairResult>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_turn_user_item: Option<fleet_core::ItemId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        running_turn_user_item: Option<fleet_core::ItemId>,
    }

    /// `Item` right before `hosted_message_id`.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct PreHostedItem {
        id: fleet_core::ItemId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<TurnId>,
        body: fleet_core::event::ItemBody,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<fleet_core::ItemId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        created_at: Option<fleet_core::Timestamp>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<fleet_core::source::SentSource>,
    }

    fn without_user_items(mut detail: SessionDetail) -> SessionDetail {
        detail.last_turn_user_item = None;
        detail.last_turn_hosted_message_id = None;
        detail.running_turn_user_item = None;
        detail.running_turn_hosted_message_id = None;
        detail
    }

    /// Direction 1: an older peer that does not know the hosted message ID
    /// fields decodes both `SessionDetail` and `Item` in JSON and `MessagePack`
    /// and preserves every field it knows.
    #[test]
    fn older_peer_reads_hosted_message_ids_as_before() {
        let mut detail = detail().expect("session detail sample");
        detail.last_turn_hosted_message_id = Some("hosted-last-1".into());
        detail.running_turn_hosted_message_id = Some("hosted-run-2".into());
        round_trip(&detail);
        let mut expected_detail = detail.clone();
        expected_detail.last_turn_hosted_message_id = None;
        expected_detail.running_turn_hosted_message_id = None;

        let mut item = super::item();
        item.order = Some(4);
        item.created_at = Some(fleet_core::Timestamp(1_700_000_000_000));
        item.source = Some(fleet_core::source::SentSource::of(
            fleet_core::source::MessageSource::Remote,
        ));
        item.hosted_message_id = Some("hosted-item-1".into());
        round_trip(&item);
        let mut expected_item = item.clone();
        expected_item.hosted_message_id = None;

        for codec in CODECS {
            let old_detail: PreHostedDetail = Frame::encode_message(codec, &detail)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            let back_detail: SessionDetail = Frame::encode_message(codec, &old_detail)
                .unwrap()
                .decode_message()
                .unwrap();
            assert_eq!(back_detail, expected_detail, "{codec:?}");

            let old_item: PreHostedItem = Frame::encode_message(codec, &item)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            let back_item: fleet_core::event::Item = Frame::encode_message(codec, &old_item)
                .unwrap()
                .decode_message()
                .unwrap();
            assert_eq!(back_item, expected_item, "{codec:?}");
        }
    }

    /// Direction 2: a newer peer accepts `SessionDetail` and `Item` payloads
    /// from an older peer where the hosted message ID fields are missing, in
    /// both JSON and `MessagePack`.
    #[test]
    fn newer_peer_accepts_missing_hosted_message_ids() {
        let expected_detail = detail().expect("session detail sample");
        assert_eq!(expected_detail.last_turn_hosted_message_id, None);
        assert_eq!(expected_detail.running_turn_hosted_message_id, None);
        let mut expected_item = super::item();
        expected_item.order = Some(5);
        expected_item.created_at = Some(fleet_core::Timestamp(1_700_000_000_000));
        assert_eq!(expected_item.hosted_message_id, None);

        for codec in CODECS {
            let old_detail: PreHostedDetail = Frame::encode_message(codec, &expected_detail)
                .unwrap()
                .decode_message()
                .unwrap();
            let decoded_detail: SessionDetail = Frame::encode_message(codec, &old_detail)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            assert_eq!(
                decoded_detail.last_turn_hosted_message_id, None,
                "{codec:?}"
            );
            assert_eq!(
                decoded_detail.running_turn_hosted_message_id, None,
                "{codec:?}"
            );
            assert_eq!(decoded_detail, expected_detail, "{codec:?}");

            let old_item: PreHostedItem = Frame::encode_message(codec, &expected_item)
                .unwrap()
                .decode_message()
                .unwrap();
            let decoded_item: fleet_core::event::Item = Frame::encode_message(codec, &old_item)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            assert_eq!(decoded_item.hosted_message_id, None, "{codec:?}");
            assert_eq!(decoded_item, expected_item, "{codec:?}");
        }
    }

    /// An older client reads a new daemon's detail: it skips the two ids and
    /// keeps every field it knows.
    #[test]
    fn an_older_client_reads_a_detail_with_turn_user_items() {
        let detail = detail().expect("session detail sample");
        assert!(detail.last_turn_user_item.is_some());
        assert!(detail.running_turn_user_item.is_some());
        round_trip(&detail);
        for codec in CODECS {
            let old: LegacyDetail = Frame::encode_message(codec, &detail)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            // What the old client knows, written back, is the new detail
            // without the two ids.
            let back: SessionDetail = Frame::encode_message(codec, &old)
                .unwrap()
                .decode_message()
                .unwrap();
            assert_eq!(back, without_user_items(detail.clone()), "{codec:?}");
        }
    }

    /// A new client reads an older daemon's detail: the two ids are absent.
    #[test]
    fn a_new_client_reads_a_detail_from_an_older_daemon() {
        let expected = without_user_items(detail().expect("session detail sample"));
        for codec in CODECS {
            let old: LegacyDetail = Frame::encode_message(codec, &expected)
                .unwrap()
                .decode_message()
                .unwrap();
            let decoded: SessionDetail = Frame::encode_message(codec, &old)
                .unwrap()
                .decode_message()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            assert_eq!(decoded.last_turn_user_item, None, "{codec:?}");
            assert_eq!(decoded.last_turn_hosted_message_id, None, "{codec:?}");
            assert_eq!(decoded.running_turn_user_item, None, "{codec:?}");
            assert_eq!(decoded.running_turn_hosted_message_id, None, "{codec:?}");
            assert_eq!(decoded, expected, "{codec:?}");
        }
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
enum LegacyAuthMessage {
    Auth(LegacyAuth),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct LegacyAuth {
    proof: Proof,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session: Option<handshake::SessionProof>,
}

#[test]
fn auth_session_proofs_round_trip_and_keep_the_old_shape_compatible() {
    let nonce = fixed_nonce();
    let proof = Proof::compute(b"token", &nonce);
    let old_shape = LegacyAuthMessage::Auth(LegacyAuth {
        proof,
        session: None,
    });
    let session = handshake::SessionProof {
        session: SessionId::new(),
        proof: Proof::compute(b"session-secret", &nonce),
    };
    let without_session = ClientMessage::Auth(Auth {
        proof,
        session: None,
        remote: None,
    });
    let with_session_old_shape = LegacyAuthMessage::Auth(LegacyAuth {
        proof,
        session: Some(session.clone()),
    });
    let with_session = ClientMessage::Auth(Auth {
        proof,
        session: Some(session),
        remote: None,
    });

    for codec in CODECS {
        let old_frame = Frame::encode_message(codec, &old_shape).unwrap();
        let current_frame = Frame::encode_message(codec, &without_session).unwrap();
        assert_eq!(current_frame.payload, old_frame.payload, "{codec:?}");
        assert_eq!(
            old_frame.decode_message::<ClientMessage>().unwrap(),
            without_session,
            "{codec:?}"
        );

        let session_frame = Frame::encode_message(codec, &with_session).unwrap();
        let previous_session_frame = Frame::encode_message(codec, &with_session_old_shape).unwrap();
        assert_eq!(
            session_frame.payload, previous_session_frame.payload,
            "Auth with a session remains byte-identical without a remote proof ({codec:?})"
        );
        assert_eq!(
            session_frame.decode_message::<ClientMessage>().unwrap(),
            with_session,
            "{codec:?}"
        );
        // A daemon that predates remote proofs ignores `Auth.remote` and
        // checks the proof and optional session as before.
        assert_eq!(
            session_frame.decode_message::<LegacyAuthMessage>().unwrap(),
            with_session_old_shape,
            "{codec:?}"
        );
    }
}

#[test]
fn every_client_message_round_trips_in_both_codecs() {
    let msgs = all_client_messages();
    assert!(msgs.len() >= 5 + all_requests().len() - 1);
    for msg in &msgs {
        round_trip(msg);
    }
}

#[test]
fn remote_auth_proof_round_trips_in_both_codecs() {
    let nonce = fixed_nonce();
    let remote = handshake::RemoteProof {
        proof: Proof::compute(b"remote secret fixture", &nonce),
        controller: Some(handshake::RemoteController {
            device: "device_1".into(),
            kind: RemoteKind::Browser,
            session: "session_1".into(),
            delegated: false,
        }),
    };
    round_trip(&remote);
    // `delegated` is additive: false stays off the wire, an older shape
    // decodes as false, and true is written.
    let undelegated = json(&remote.controller);
    assert_eq!(
        undelegated,
        r#"{"device":"device_1","kind":"browser","session":"session_1"}"#
    );
    assert_eq!(
        serde_json::from_str::<handshake::RemoteController>(&undelegated).unwrap(),
        remote.controller.clone().unwrap()
    );
    let delegated = handshake::RemoteController {
        kind: RemoteKind::Hosted,
        delegated: true,
        ..remote.controller.clone().unwrap()
    };
    assert_eq!(
        json(&delegated),
        r#"{"device":"device_1","kind":"hosted","session":"session_1","delegated":true}"#
    );
    round_trip(&delegated);
    round_trip(&handshake::RemoteProof {
        proof: Proof::compute(b"remote secret fixture", &nonce),
        controller: None,
    });

    let secret = handshake::RemoteSecret::generate();
    let proof = secret.proof(&nonce);
    assert!(secret.verify(&nonce, &proof));
    assert!(!secret.verify(&Nonce([u8::MAX; 32]), &proof));
    assert_eq!(format!("{secret:?}"), "RemoteSecret([redacted])");
}

#[test]
fn remote_wire_kinds_round_trip_in_both_codecs() {
    round_trip(&ClientKind::Remote);
    round_trip(&CallerKind::Remote);
    round_trip(&Catalog::RemoteControl);
    round_trip(&EventBody::CatalogChanged(Catalog::RemoteControl));
}

#[test]
fn every_server_message_round_trips_in_both_codecs() {
    let msgs = all_server_messages();
    assert!(msgs.len() >= all_responses().len() + all_events().len());
    for msg in &msgs {
        round_trip(msg);
    }
}

/// The user items of a session's last and running turns are optional and
/// additive: an older daemon's detail (without them) decodes as `None`, and
/// `None` is not written.
#[test]
fn session_detail_turn_user_items_are_optional_and_additive() {
    let mut detail = all_responses()
        .into_iter()
        .find_map(|response| match response {
            ResponseBody::SessionDetail(detail) => Some(*detail),
            _ => None,
        })
        .expect("session detail sample");
    assert_eq!(detail.last_turn_user_item, Some(item_id()));
    assert!(detail.running_turn_user_item.is_some());
    round_trip(&ResponseBody::SessionDetail(Box::new(detail.clone())));

    let mut older = serde_json::to_value(&detail).unwrap();
    for field in ["last_turn_user_item", "running_turn_user_item"] {
        assert!(older.get(field).is_some(), "{field}");
        older.as_object_mut().unwrap().remove(field);
    }
    let decoded: response::SessionDetail = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.last_turn_user_item, None);
    assert_eq!(decoded.running_turn_user_item, None);

    detail.last_turn_user_item = None;
    detail.running_turn_user_item = None;
    let without = serde_json::to_value(detail).unwrap();
    assert!(without.get("last_turn_user_item").is_none());
    assert!(without.get("running_turn_user_item").is_none());
}

#[test]
fn hosted_message_ids_are_optional_and_additive() {
    let mut detail = all_responses()
        .into_iter()
        .find_map(|response| match response {
            ResponseBody::SessionDetail(detail) => Some(*detail),
            _ => None,
        })
        .expect("session detail sample");
    detail.last_turn_hosted_message_id = Some("hosted-last".into());
    detail.running_turn_hosted_message_id = Some("hosted-running".into());
    round_trip(&ResponseBody::SessionDetail(Box::new(detail.clone())));

    let mut older_detail = serde_json::to_value(&detail).unwrap();
    for field in [
        "last_turn_hosted_message_id",
        "running_turn_hosted_message_id",
    ] {
        assert!(older_detail.get(field).is_some(), "{field}");
        older_detail.as_object_mut().unwrap().remove(field);
    }
    let decoded_detail: response::SessionDetail = serde_json::from_value(older_detail).unwrap();
    assert_eq!(decoded_detail.last_turn_hosted_message_id, None);
    assert_eq!(decoded_detail.running_turn_hosted_message_id, None);

    detail.last_turn_hosted_message_id = None;
    detail.running_turn_hosted_message_id = None;
    let without_detail = serde_json::to_value(&detail).unwrap();
    assert!(without_detail.get("last_turn_hosted_message_id").is_none());
    assert!(
        without_detail
            .get("running_turn_hosted_message_id")
            .is_none()
    );

    let mut item = item();
    item.hosted_message_id = Some("hosted-item-1".into());
    round_trip(&ResponseBody::Transcript(Page::last(vec![item.clone()])));

    let mut older_item = serde_json::to_value(&item).unwrap();
    assert_eq!(older_item["hosted_message_id"], "hosted-item-1");
    older_item
        .as_object_mut()
        .unwrap()
        .remove("hosted_message_id");
    let decoded_item: Item = serde_json::from_value(older_item).unwrap();
    assert_eq!(decoded_item.hosted_message_id, None);

    item.hosted_message_id = None;
    let without_item = serde_json::to_value(&item).unwrap();
    assert!(without_item.get("hosted_message_id").is_none());
}

#[test]
fn schedule_send_cadence_is_optional_on_the_wire() {
    let one_shot = serde_json::json!({
        "method": "schedule_send",
        "params": {
            "session": session_id(),
            "input": {"content": [{"type": "text", "text": "check the build"}]},
            "due_at": 1_700_000_000_000_i64
        }
    });
    let mut recurring = one_shot.clone();
    recurring["params"]["every_s"] = serde_json::json!(3600);
    for request in [one_shot, recurring] {
        let decoded: RequestBody = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), request);
    }
}

#[test]
fn scheduled_creator_notice_session_is_optional_and_additive() {
    use fleet_core::scheduled::ScheduledCreator;
    let creator = ScheduledCreator::Session {
        tree: vec![session_id()],
        floor: fleet_core::model::PermissionMode::Ask,
        process: None,
        notify: Some(session_id()),
    };
    round_trip(&creator);

    let mut older = serde_json::to_value(&creator).unwrap();
    assert!(older.as_object_mut().unwrap().remove("notify").is_some());
    let decoded: ScheduledCreator = serde_json::from_value(older).unwrap();
    assert!(matches!(
        decoded,
        ScheduledCreator::Session { notify: None, .. }
    ));

    let without = serde_json::to_value(&decoded).unwrap();
    assert!(without.get("notify").is_none());
}

#[test]
fn daemon_status_caller_views_are_optional_and_additive() {
    let mut status = all_responses()
        .into_iter()
        .find_map(|response| match response {
            ResponseBody::DaemonStatus(status) => Some(status),
            _ => None,
        })
        .expect("daemon status sample");
    status.caller = Some(CallerView {
        kind: CallerKind::Session,
        session: Some(session_id()),
    });
    status.shared_sessions = Some(SharedSessionsView {
        leads_own_session: true,
        recorded: 2,
        unknown: false,
    });
    round_trip(&ResponseBody::DaemonStatus(status.clone()));

    let mut older = serde_json::to_value(&status).unwrap();
    older.as_object_mut().unwrap().remove("caller");
    older.as_object_mut().unwrap().remove("shared_sessions");
    let decoded: DaemonStatus = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.caller, None);
    assert_eq!(decoded.shared_sessions, None);

    status.caller = None;
    status.shared_sessions = None;
    let without_views = serde_json::to_value(status).unwrap();
    assert!(without_views.get("caller").is_none());
    assert!(without_views.get("shared_sessions").is_none());
}

#[test]
fn daemon_status_build_error_is_optional_and_old_clients_ignore_it() {
    #[derive(Deserialize)]
    #[serde(tag = "type", content = "data", rename_all = "snake_case")]
    enum LegacyResponse {
        DaemonStatus {
            daemon: DaemonInfo,
            epoch: Epoch,
            counters: DaemonCounters,
        },
    }

    let mut status = all_responses()
        .into_iter()
        .find_map(|response| match response {
            ResponseBody::DaemonStatus(status) => Some(status),
            _ => None,
        })
        .expect("daemon status sample");
    let older = serde_json::to_value(&status).unwrap();
    assert!(older.get("agent_build_error").is_none());
    assert!(older.get("codex_threads_problem").is_none());
    assert!(older.get("in_job").is_none());
    let decoded = serde_json::from_value::<DaemonStatus>(older).unwrap();
    assert_eq!((decoded.agent_build_error, decoded.in_job), (None, false));
    assert_eq!(decoded.codex_threads_problem, None);
    status.in_job = true;
    let with_job = serde_json::to_value(&status).unwrap();
    assert_eq!(with_job.get("in_job"), Some(&serde_json::Value::Bool(true)));
    assert!(
        serde_json::from_value::<DaemonStatus>(with_job)
            .unwrap()
            .in_job
    );
    status.in_job = false;

    status.agent_build_error = Some("Ferric startup check failed".into());
    status.codex_threads_problem = Some("EOF at line 1".into());
    let response = ResponseBody::DaemonStatus(status.clone());
    round_trip(&response);
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &response).unwrap();
        let LegacyResponse::DaemonStatus {
            daemon,
            epoch,
            counters,
        } = frame.decode_message().unwrap();
        assert_eq!(daemon, status.daemon);
        assert_eq!(epoch, status.epoch);
        assert_eq!(counters, status.counters);
    }
}

#[test]
fn canopy_web_link_debug_redacts_all_nested_wire_carriers() {
    let url = format!(
        "https://canopy.example/api/v1/desktop-app/auth-link/consume?token={}",
        std::process::id()
    );
    let link = fleet_core::canopy::CanopyWebLink { url: url.clone() };
    let body = ResponseBody::CanopyWebLink(link.clone());
    let response = Response::ok(58, body.clone());
    let message = ServerMessage::Response(response.clone());

    let debug = [
        format!("{link:?}"),
        format!("{body:?}"),
        format!("{response:?}"),
        format!("{message:?}"),
    ]
    .join("\n");
    assert!(
        !debug.contains(url.as_str()),
        "nested debug leaked the Canopy URL"
    );
    assert!(
        debug.matches("<redacted>").count() == 4,
        "every wire carrier redacts the link"
    );

    let wire = json(&response);
    assert!(
        wire.contains(url.as_str()),
        "the wire response must retain the URL"
    );
}

#[test]
fn session_mcp_call_contract() {
    use serde_json::json;

    let mut wire = json!({"method":"call_session_mcp_tool","params":{
        "server":"docs","tool":"search","arguments":{"query":"fixture-detail"}
    }});
    let request: RequestBody = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap(), wire);
    assert!(!format!("{request:?}").contains("fixture-detail"));
    round_trip(&request);
    for input in [json!([]), json!(null), json!("fixture-detail")] {
        wire["params"]["arguments"] = input;
        let error = serde_json::from_value::<RequestBody>(wire.clone()).unwrap_err();
        assert!(!error.to_string().contains("fixture-detail"));
    }
    let bad = json!({"type":"session_mcp_tool_result","data":{"content":"fixture-detail"}});
    let error = serde_json::from_value::<ResponseBody>(bad).unwrap_err();
    assert!(!error.to_string().contains("fixture-detail"));
    for data in [
        json!({"content":[{"type":"text","text":"fixture-detail"}]}),
        json!({"content":[],"isError":true,"structuredContent":{"value":"fixture-detail"}}),
    ] {
        let wire = json!({"type":"session_mcp_tool_result","data":data});
        let reply: ResponseBody = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&reply).unwrap(), wire);
        assert!(!format!("{reply:?}").contains("fixture-detail"));
        round_trip(&reply);
    }
}

#[test]
fn request_catalog_covers_every_method_name_once() {
    let mut names: Vec<_> = all_requests().iter().map(RequestBody::method).collect();
    let total = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), total);
    assert_eq!(total, RequestBody::METHODS.len());
    // The `method` helper must equal the serialized tag.
    for body in all_requests() {
        let v = serde_json::to_value(&body).unwrap();
        assert_eq!(v["method"], body.method());
    }
}

#[test]
fn typed_codec_streams_mixed_codecs() {
    let mut client = ClientCodec::new(Codec::Json);
    let mut server = ServerCodec::new(Codec::MessagePack);
    let mut wire = BytesMut::new();
    client.encode(ClientMessage::LeaseRenew, &mut wire).unwrap();
    client.set_codec(Codec::MessagePack);
    client.encode(ClientMessage::Goodbye, &mut wire).unwrap();
    assert_eq!(
        server.decode(&mut wire).unwrap(),
        Some(Ok(ClientMessage::LeaseRenew))
    );
    assert_eq!(
        server.decode(&mut wire).unwrap(),
        Some(Ok(ClientMessage::Goodbye))
    );
    assert_eq!(server.decode(&mut wire).unwrap(), None);
}

#[test]
fn typed_decode_reports_garbage_payload_as_a_non_fatal_item() {
    let mut wire = BytesMut::new();
    let frame = Frame::new(Codec::Json, bytes::Bytes::from_static(b"{\"nope\":1}"));
    FrameCodec::new().encode(frame, &mut wire).unwrap();
    let failure = ServerCodec::new(Codec::Json)
        .decode(&mut wire)
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(failure.codec, Codec::Json);
    assert_eq!(failure.salvage, Salvage::Nothing);
    assert!(wire.is_empty(), "the bad frame is consumed");
}

#[test]
fn encode_respects_frame_limit_and_restores_buffer() {
    let mut buf = BytesMut::from(&b"keep"[..]);
    let big = ServerMessage::Response(Response::err(1, ProtoError::internal("x".repeat(100))));
    let err = encode_message_into(&mut buf, Codec::Json, &big, 50).unwrap_err();
    assert!(
        matches!(err, CodecError::Frame(FrameError::TooLarge { max: 50, .. })),
        "{err}"
    );
    assert_eq!(&buf[..], b"keep");
}

#[tokio::test]
async fn framed_duplex_round_trip() {
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    let (a, b) = tokio::io::duplex(64); // tiny pipe forces partial reads/writes
    let mut client = Framed::new(a, ClientCodec::new(Codec::MessagePack));
    let mut server = Framed::new(b, ServerCodec::new(Codec::Json));

    let msgs = all_client_messages();
    let expected = msgs.clone();
    let sender = tokio::spawn(async move {
        for m in msgs {
            client.send(m).await.unwrap();
        }
        client
    });
    for want in expected {
        assert_eq!(server.next().await.unwrap().unwrap().unwrap(), want);
    }
    let _client = sender.await.unwrap();
}

// ---- subscription filter ---------------------------------------------------

fn delta() -> EventBody {
    EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ItemDelta {
            item: item_id(),
            delta: Delta::Text { text: "x".into() },
        }),
    }
}

#[test]
fn default_filter_matches_everything_but_deltas() {
    let f = SubscriptionFilter::default();
    for ev in all_events() {
        let is_delta = matches!(&ev, EventBody::Session { event, .. } if event.kind.is_delta());
        // Command sets are opt-in too (`command_sets_reach_only_explicit_opt_in_subscriptions`),
        // and so are catalog changes (`catalog_changes_reach_only_subscriptions_that_ask`).
        let opt_in = matches!(
            &ev,
            EventBody::SessionCommands(_)
                | EventBody::CatalogChanged(_)
                | EventBody::BackgroundJobFinished { .. }
        );
        assert_eq!(f.matches(&ev), !is_delta && !opt_in, "{ev:?}");
    }
    assert!(!f.matches(&delta()));
    assert!(
        SubscriptionFilter {
            include_deltas: true,
            ..f
        }
        .matches(&delta())
    );
}

#[test]
fn topics_switch_families_off_but_never_snapshot_required() {
    let f = SubscriptionFilter {
        topics: Topics::NONE,
        include_deltas: true,
        include_commands: true,
        sessions: vec![session_id()],
        ..Default::default()
    };
    for ev in all_events() {
        let snapshot = matches!(ev, EventBody::SnapshotRequired { .. });
        assert_eq!(f.matches(&ev), snapshot, "{ev:?}");
    }
    let only_wt = SubscriptionFilter {
        topics: Topics {
            worktrees: true,
            ..Topics::NONE
        },
        ..Default::default()
    };
    assert!(only_wt.matches(&EventBody::WorktreeRemoved {
        id: worktree_id(),
        project: project_id()
    }));
    assert!(!only_wt.matches(&EventBody::ProjectRemoved { id: project_id() }));
}

#[test]
fn project_scope_applies_to_projects_worktrees_and_their_sessions() {
    let other = fleet_core::ProjectId::new();
    let mine = SubscriptionFilter {
        projects: vec![project_id()],
        ..Default::default()
    };
    let theirs = SubscriptionFilter {
        projects: vec![other],
        ..Default::default()
    };
    for ev in all_events() {
        if matches!(ev, EventBody::SnapshotRequired { .. }) {
            assert!(theirs.matches(&ev));
            continue;
        }
        // A command set never matches by project scope (it needs the session
        // listed and the opt-in); a catalog change needs its opt-in.
        let attributed = !matches!(&ev, EventBody::Session { project: None, .. })
            && !matches!(
                &ev,
                EventBody::SessionCommands(_)
                    | EventBody::CatalogChanged(_)
                    | EventBody::BackgroundJobFinished { .. }
            );
        assert!(!theirs.matches(&ev), "{ev:?}");
        assert_eq!(mine.matches(&ev), attributed, "{ev:?}");
    }
}

#[test]
fn session_scope_is_additive_with_project_scope() {
    let f = SubscriptionFilter {
        sessions: vec![session_id()],
        ..Default::default()
    };
    // Listed session passes even when the event has no project attribution.
    assert!(f.matches(&all_events()[1]));
    let stranger = fleet_core::SessionId::new();
    let f = SubscriptionFilter {
        sessions: vec![stranger],
        ..Default::default()
    };
    assert!(!f.matches(&all_events()[1]));
    // A listed session OR a listed project is enough.
    let f = SubscriptionFilter {
        sessions: vec![stranger],
        projects: vec![project_id()],
        ..Default::default()
    };
    assert!(f.matches(&EventBody::SessionUpserted(session())));
}

#[test]
fn filter_lists_are_bounded() {
    let at_cap = SubscriptionFilter {
        projects: (0..SubscriptionFilter::MAX_IDS)
            .map(|_| fleet_core::ProjectId::new())
            .collect(),
        sessions: (0..SubscriptionFilter::MAX_IDS)
            .map(|_| fleet_core::SessionId::new())
            .collect(),
        ..Default::default()
    };
    assert!(at_cap.validate().is_ok());

    let mut too_many_projects = at_cap.clone();
    too_many_projects
        .projects
        .push(fleet_core::ProjectId::new());
    let err = too_many_projects.validate().unwrap_err();
    assert!(err.contains("projects"), "{err}");

    let mut too_many_sessions = at_cap;
    too_many_sessions
        .sessions
        .push(fleet_core::SessionId::new());
    let err = too_many_sessions.validate().unwrap_err();
    assert!(err.contains("sessions"), "{err}");
}

#[test]
fn normalized_filters_match_exactly_like_a_linear_scan() {
    // Many ids, shuffled with duplicates: after `normalize`, binary search
    // must agree with `contains` for members and non-members alike.
    let mut projects: Vec<_> = (0..200).map(|_| fleet_core::ProjectId::new()).collect();
    let mut sessions: Vec<_> = (0..200).map(|_| fleet_core::SessionId::new()).collect();
    let listed_project = projects[137];
    let listed_session = sessions[42];
    projects.reverse();
    sessions.reverse();
    projects.push(listed_project);
    sessions.push(listed_session);
    let mut f = SubscriptionFilter {
        projects,
        sessions,
        ..Default::default()
    };
    f.normalize();
    assert_eq!((f.projects.len(), f.sessions.len()), (200, 200), "dedup");
    assert!(f.projects.is_sorted() && f.sessions.is_sorted());

    let session_in = |s, p| {
        let mut ev = session();
        ev.id = s;
        ev.project_id = p;
        f.matches(&EventBody::SessionUpserted(ev))
    };
    assert!(session_in(listed_session, None));
    assert!(session_in(
        fleet_core::SessionId::new(),
        Some(listed_project)
    ));
    assert!(!session_in(fleet_core::SessionId::new(), None));
    assert!(!session_in(
        fleet_core::SessionId::new(),
        Some(fleet_core::ProjectId::new())
    ));
    assert!(f.matches(&EventBody::ProjectRemoved { id: listed_project }));
    assert!(!f.matches(&EventBody::ProjectRemoved {
        id: fleet_core::ProjectId::new()
    }));
    // The wire shape is a plain list in either order.
    let wire = serde_json::to_value(&f).unwrap();
    assert_eq!(wire["projects"].as_array().unwrap().len(), 200);
}

#[test]
fn filter_deserializes_from_empty_object() {
    let f: SubscriptionFilter = serde_json::from_str("{}").unwrap();
    assert_eq!(f, SubscriptionFilter::default());
}

// ---- validation at the boundary -------------------------------------------

#[test]
fn create_worktree_rejects_path_traversal_slug() {
    let wire = format!(
        r#"{{"method":"create_worktree","params":{{"project":"{}","slug":"../../etc"}}}}"#,
        project_id()
    );
    assert!(serde_json::from_str::<RequestBody>(&wire).is_err());
    let ok = format!(
        r#"{{"method":"create_worktree","params":{{"project":"{}","slug":"fern-a1b2"}}}}"#,
        project_id()
    );
    assert!(serde_json::from_str::<RequestBody>(&ok).is_ok());
}

#[test]
fn unit_methods_need_no_params_and_unknown_methods_fail() {
    assert_eq!(
        serde_json::from_str::<RequestBody>(r#"{"method":"ping"}"#).unwrap(),
        RequestBody::Ping
    );
    assert!(serde_json::from_str::<RequestBody>(r#"{"method":"nope"}"#).is_err());
}

#[test]
fn response_result_uses_ok_err_tags() {
    let ok = Response::ok(1, ResponseBody::Pong);
    assert_eq!(json(&ok), r#"{"id":1,"result":{"ok":{"type":"pong"}}}"#);
    let err = Response::err(2, ProtoError::not_found("no such session"));
    assert_eq!(
        json(&err),
        r#"{"id":2,"result":{"err":{"code":"not_found","message":"no such session"}}}"#
    );
    for r in [ok, err] {
        round_trip(&r);
    }
}

#[test]
fn endpoint_api_extensions_leave_legacy_list_decodable() {
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum LegacyApi {
        Anthropic,
        OpenAiResponses,
        OpenAiChat,
    }

    #[derive(Deserialize)]
    struct LegacyProfile {
        api: LegacyApi,
    }

    #[derive(Deserialize)]
    struct LegacyInfo {
        profile: LegacyProfile,
    }

    #[derive(Deserialize)]
    #[serde(tag = "type", content = "data", rename_all = "snake_case")]
    enum LegacyBody {
        Endpoints(Vec<LegacyInfo>),
    }

    let mut reply = all_responses()
        .into_iter()
        .find(|body| matches!(body, ResponseBody::Endpoints(_)))
        .unwrap();
    round_trip(&reply);
    reply.retain_legacy_endpoint_apis();
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &reply).unwrap();
        let LegacyBody::Endpoints(endpoints) = frame.decode_message().unwrap();
        assert_eq!(endpoints.len(), 1);
        assert!(matches!(endpoints[0].profile.api, LegacyApi::Anthropic));
    }
}

#[test]
fn endpoint_api_extensions_decode_future_values_without_losing_the_list() {
    let reply = all_responses()
        .into_iter()
        .find(|body| matches!(body, ResponseBody::Endpoints(_)))
        .unwrap();
    let mut future = serde_json::to_value(reply).unwrap();
    future["data"][1]["profile"]["api"] = "future_provider".into();
    let future = serde_json::from_value::<ResponseBody>(future).unwrap();
    let ResponseBody::Endpoints(endpoints) = &future else {
        panic!("expected endpoint list");
    };
    assert_eq!(endpoints.len(), 2);
    assert_eq!(json(&endpoints[1].profile.api), r#""unknown""#);
    round_trip(&future);
}

#[test]
fn attach_outcomes_are_tagged_and_failures_keep_their_error_class() {
    let failed = AttachResult {
        path: "/src/elsewhere".into(),
        outcome: AttachOutcome::Failed(ProtoError::new(ErrorCode::Conflict, "taken")),
    };
    assert_eq!(
        json(&failed),
        r#"{"path":"/src/elsewhere","outcome":{"status":"failed","data":{"code":"conflict","message":"taken"}}}"#
    );
    round_trip(&failed);
    assert!(failed.outcome.entry().is_none());
    let entry = WorktreeEntry {
        worktree: attached_worktree(),
        status: None,
        pull_request: None,
        diff_provenance: None,
    };
    let attached = AttachOutcome::AlreadyAttached(entry.clone());
    assert_eq!(attached.entry(), Some(&entry));
    assert!(json(&attached).starts_with(r#"{"status":"already_attached","data":{"worktree":"#));
}

#[test]
fn a_missing_checkout_is_an_optional_status_flag() {
    // Old statuses carry no flag; a present checkout never writes one.
    let status = worktree_status();
    assert!(!json(&status).contains("missing"));
    let old: fleet_core::model::WorktreeStatus = serde_json::from_str(&json(&status)).unwrap();
    assert!(!old.missing);
    let gone = fleet_core::model::WorktreeStatus {
        missing: true,
        ..status
    };
    assert!(json(&gone).contains(r#""missing":true"#));
    round_trip(&gone);
}

#[test]
fn a_rebase_in_progress_is_an_optional_status_field() {
    // Not rebasing: encoded as before the field existed, and an old status
    // decodes as not rebasing.
    let status = worktree_status();
    assert!(!json(&status).contains("rebasing"));
    let old: fleet_core::model::WorktreeStatus = serde_json::from_str(&json(&status)).unwrap();
    assert_eq!(old.rebasing, None);
    // Mid-rebase HEAD is detached: no branch, and the one being rebased.
    let rebasing = fleet_core::model::WorktreeStatus {
        branch: None,
        rebasing: Some("permission-mode-switching".into()),
        ..status
    };
    assert!(json(&rebasing).contains(r#""rebasing":"permission-mode-switching""#));
    assert_eq!(
        rebasing.checked_out_branch(),
        Some("permission-mode-switching")
    );
    round_trip(&rebasing);
}

#[test]
fn update_worktree_tells_absent_from_null_from_a_label_in_both_codecs() {
    let id = worktree_id();
    let body = |label| RequestBody::UpdateWorktree {
        id,
        label,
        pinned: None,
    };
    for (value, wire) in [
        (
            body(Change::Keep),
            r#"{"id":"wt_00000000000000000000000208"}"#,
        ),
        (
            body(Change::Reset),
            r#"{"id":"wt_00000000000000000000000208","label":null}"#,
        ),
        (
            body(Change::Set("Fix login".into())),
            r#"{"id":"wt_00000000000000000000000208","label":"Fix login"}"#,
        ),
        (
            RequestBody::UpdateWorktree {
                id,
                label: Change::Keep,
                pinned: Some(true),
            },
            r#"{"id":"wt_00000000000000000000000208","pinned":true}"#,
        ),
    ] {
        assert_eq!(
            json(&value),
            format!(r#"{{"method":"update_worktree","params":{wire}}}"#)
        );
        round_trip(&value);
        let parsed: RequestBody = serde_json::from_str(&format!(
            r#"{{"method":"update_worktree","params":{wire}}}"#
        ))
        .unwrap();
        assert_eq!(parsed, value);
    }
    assert!(RequestBody::is_known_method("update_worktree"));
}

#[test]
fn move_requests_encode_both_sides_and_round_trip_in_both_codecs() {
    use fleet_core::order::Place;

    let project = project_id();
    let project_anchor = fleet_core::ProjectId::from_uuid(uuid::Uuid::from_u128(0x0102));
    let worktree = worktree_id();
    let worktree_anchor = fleet_core::WorktreeId::from_uuid(uuid::Uuid::from_u128(0x0203));
    let session = session_id();
    let session_anchor = fleet_core::SessionId::from_uuid(uuid::Uuid::from_u128(0x0304));
    let cases = [
        (
            RequestBody::MoveProject {
                project,
                anchor: project_anchor,
                place: Place::Before,
            },
            "before",
        ),
        (
            RequestBody::MoveProject {
                project,
                anchor: project_anchor,
                place: Place::After,
            },
            "after",
        ),
        (
            RequestBody::MoveWorktree {
                worktree,
                anchor: worktree_anchor,
                place: Place::Before,
            },
            "before",
        ),
        (
            RequestBody::MoveWorktree {
                worktree,
                anchor: worktree_anchor,
                place: Place::After,
            },
            "after",
        ),
        (
            RequestBody::MoveSession {
                session,
                anchor: session_anchor,
                place: Place::Before,
            },
            "before",
        ),
        (
            RequestBody::MoveSession {
                session,
                anchor: session_anchor,
                place: Place::After,
            },
            "after",
        ),
    ];

    for (body, expected_place) in cases {
        let encoded = serde_json::to_value(&body).unwrap();
        assert_eq!(encoded["params"]["place"], expected_place);
        assert_eq!(
            serde_json::from_value::<RequestBody>(encoded).unwrap(),
            body
        );
        round_trip(&body);
    }
}

#[test]
fn claude_setting_sources_tell_a_reset_from_a_choice_of_none_in_both_codecs() {
    use fleet_core::setting_sources::SettingSources;
    use fleet_protocol::{ClaudeSettingSources, ResponseBody, SettingSourcesOrigin};
    let set = |sources| RequestBody::SetClaudeSettingSources { sources };
    for (value, wire) in [
        (set(None), r#"{"sources":null}"#),
        (set(Some(SettingSources::NONE)), r#"{"sources":{}}"#),
        (
            set(Some("user,local".parse().unwrap())),
            r#"{"sources":{"user":true,"local":true}}"#,
        ),
    ] {
        let text = format!(r#"{{"method":"set_claude_setting_sources","params":{wire}}}"#);
        assert_eq!(json(&value), text);
        round_trip(&value);
        assert_eq!(serde_json::from_str::<RequestBody>(&text).unwrap(), value);
    }
    // Absent reads as a reset, like null.
    let bare: RequestBody =
        serde_json::from_str(r#"{"method":"set_claude_setting_sources","params":{}}"#).unwrap();
    assert_eq!(bare, set(None));
    assert_eq!(
        json(&RequestBody::GetClaudeSettingSources),
        r#"{"method":"get_claude_setting_sources"}"#
    );
    assert!(RequestBody::is_known_method("get_claude_setting_sources"));
    assert!(RequestBody::is_known_method("set_claude_setting_sources"));

    // The answer: no `config` when config.toml does not set the key, and an
    // origin newer than this build reads as unknown.
    let answer = ResponseBody::ClaudeSettingSources(ClaudeSettingSources {
        sources: SettingSources::NONE,
        origin: SettingSourcesOrigin::Default,
        config: None,
    });
    assert_eq!(
        json(&answer),
        r#"{"type":"claude_setting_sources","data":{"sources":{},"origin":"default"}}"#
    );
    round_trip(&answer);
    let newer: ClaudeSettingSources =
        serde_json::from_str(r#"{"sources":{"project":true},"origin":"policy"}"#).unwrap();
    assert_eq!(newer.origin, SettingSourcesOrigin::Unknown);
    assert!(fleet_protocol::handshake::feature::serves(
        fleet_protocol::handshake::feature::CLAUDE_SETTING_SOURCES
    ));
}

#[test]
fn limits_name_their_keys_and_tell_a_reset_from_a_value_in_both_codecs() {
    use fleet_core::limits::{LimitApplies, LimitKey, LimitUnit};
    use fleet_protocol::{LimitChange, LimitInfo, LimitOrigin, LimitsInfo, ResponseBody};
    let set = |key: &str, value| RequestBody::SetLimits {
        changes: vec![LimitChange {
            key: key.into(),
            value,
        }],
    };
    for (value, wire) in [
        (
            set("max_tree_concurrency", Some(64)),
            r#"{"changes":[{"key":"max_tree_concurrency","value":64}]}"#,
        ),
        (
            set("notice_quiet", None),
            r#"{"changes":[{"key":"notice_quiet","value":null}]}"#,
        ),
    ] {
        let text = format!(r#"{{"method":"set_limits","params":{wire}}}"#);
        assert_eq!(json(&value), text);
        round_trip(&value);
        assert_eq!(serde_json::from_str::<RequestBody>(&text).unwrap(), value);
    }
    // An absent value is a reset, like null.
    let bare: RequestBody = serde_json::from_str(
        r#"{"method":"set_limits","params":{"changes":[{"key":"notice_quiet"}]}}"#,
    )
    .unwrap();
    assert_eq!(bare, set("notice_quiet", None));
    assert_eq!(json(&RequestBody::GetLimits), r#"{"method":"get_limits"}"#);
    assert!(RequestBody::is_known_method("get_limits"));
    assert!(RequestBody::is_known_method("set_limits"));

    // The answer: `config` and `running` only when they say something, and a
    // limit, unit, origin or timing newer than this build still decodes.
    let entry = LimitInfo {
        key: "max_delegation_depth".into(),
        value: 10,
        origin: LimitOrigin::Default,
        config: None,
        default: 10,
        min: 0,
        max: 32,
        unit: LimitUnit::Count,
        applies: LimitApplies::Live,
        running: None,
    };
    let answer = ResponseBody::Limits(LimitsInfo {
        limits: vec![entry.clone()],
        notes: Vec::new(),
    });
    assert_eq!(
        json(&answer),
        r#"{"type":"limits","data":{"limits":[{"key":"max_delegation_depth","value":10,"origin":"default","default":10,"min":0,"max":32,"unit":"count","applies":"live"}]}}"#
    );
    round_trip(&answer);
    assert_eq!(entry.known_key(), Some(LimitKey::MaxDelegationDepth));
    // Notes ride along only when there are some; an older answer has none.
    let noted = ResponseBody::Limits(LimitsInfo {
        limits: Vec::new(),
        notes: vec!["a few busy trees can use every live session".into()],
    });
    assert_eq!(
        json(&noted),
        r#"{"type":"limits","data":{"limits":[],"notes":["a few busy trees can use every live session"]}}"#
    );
    round_trip(&noted);
    let newer: LimitInfo = serde_json::from_str(
        r#"{"key":"max_gpu_hours","value":3,"origin":"policy","default":1,"min":0,"max":9,"unit":"hours","applies":"never","running":2}"#,
    )
    .unwrap();
    assert_eq!(newer.known_key(), None);
    assert_eq!(
        (newer.origin, newer.unit, newer.applies),
        (
            LimitOrigin::Unknown,
            LimitUnit::Unknown,
            LimitApplies::Unknown
        )
    );
    assert_eq!(newer.in_force(), 2);
    assert!(fleet_protocol::handshake::feature::serves(
        fleet_protocol::handshake::feature::DAEMON_LIMITS
    ));
    assert_eq!(
        serde_json::to_string(&EventBody::CatalogChanged(Catalog::Limits)).unwrap(),
        r#"{"type":"catalog_changed","data":{"kind":"limits"}}"#
    );
    round_trip(&EventBody::CatalogChanged(Catalog::Limits));
}

#[test]
fn worktree_reuse_fields_are_optional_and_requests_have_safe_defaults() {
    // A live worktree and a default project encode as before reuse existed,
    // and rows from an older daemon decode as live with the default policy.
    let live = worktree();
    assert!(!json(&live).contains("recyclable_since"), "{}", json(&live));
    let old: fleet_core::model::Worktree = serde_json::from_str(&json(&live)).unwrap();
    assert_eq!(old.recyclable_since, None);
    let plain = project();
    assert!(!json(&plain).contains("reuse"), "{}", json(&plain));
    let old: fleet_core::model::Project = serde_json::from_str(&json(&plain)).unwrap();
    assert!(old.reuse.is_default());

    // A recyclable, reused worktree and a project policy round-trip in both
    // codecs with the exact JSON names clients read.
    let reused = fleet_core::model::Worktree {
        recyclable_since: Some(T0),
        created_by: Some(fleet_core::model::WorktreeCreation {
            via: fleet_core::model::CreatedVia::Delegate,
            kind: fleet_core::model::CreationKind::Reuse,
            client: None,
            session: Some(session_id()),
            worktree: None,
            reused_from: Some(worktree_id()),
            reused_branch: None,
            agent: false,
        }),
        ..worktree()
    };
    let v = serde_json::to_value(&reused).unwrap();
    assert_eq!(v["recyclable_since"], serde_json::json!(T0.as_millis()));
    assert_eq!(v["created_by"]["kind"], "reuse");
    assert_eq!(
        v["created_by"]["reused_from"],
        serde_json::json!(worktree_id())
    );
    round_trip(&reused);
    round_trip(&EventBody::WorktreeUpserted(reused));
    let policy = fleet_core::model::Project {
        reuse: fleet_core::model::WorktreeReuse {
            warm_pool: Some(3),
            keep: vec!["references/".into()],
        },
        ..project()
    };
    assert_eq!(
        serde_json::to_value(&policy).unwrap()["reuse"],
        serde_json::json!({"warm_pool": 3, "keep": ["references/"]})
    );
    round_trip(&policy);

    // Omitted request fields mean the cautious thing: recycle marks (it is
    // what the call is for), nothing is forced, nothing falls back to a new
    // worktree, and a project update leaves the policy alone.
    let RequestBody::RecycleWorktree {
        recyclable, force, ..
    } = serde_json::from_value(serde_json::json!({
        "method": "recycle_worktree",
        "params": {"id": worktree_id()},
    }))
    .unwrap()
    else {
        panic!("not recycle_worktree");
    };
    assert!(recyclable);
    assert!(!force);
    let RequestBody::ReuseWorktree {
        worktree,
        create_if_none,
        force,
        ..
    } = serde_json::from_value(serde_json::json!({
        "method": "reuse_worktree",
        "params": {"project": project_id()},
    }))
    .unwrap()
    else {
        panic!("not reuse_worktree");
    };
    assert_eq!(worktree, None);
    assert!(!create_if_none);
    assert!(!force);
    let RequestBody::UpdateProject { reuse, .. } = serde_json::from_value(serde_json::json!({
        "method": "update_project",
        "params": {"id": project_id(), "source": "https://example.com/demo.git"},
    }))
    .unwrap() else {
        panic!("not update_project");
    };
    assert_eq!(reuse, None);

    // A hint state newer than this build is not an error.
    let state: fleet_protocol::response::WorktreeHintState =
        serde_json::from_str(r#""hibernating""#).unwrap();
    assert_eq!(state, fleet_protocol::response::WorktreeHintState::Unknown);
    assert!(Manifest::current().has_feature("worktree.reuse"));
}

#[test]
fn worktree_label_and_creation_attribution_are_optional_row_and_event_fields() {
    // No label or attribution: the row encodes as it did before these fields
    // existed, and an old row decodes with neither.
    let plain = worktree();
    assert!(!json(&plain).contains("label"), "{}", json(&plain));
    assert!(!json(&plain).contains("created_by"), "{}", json(&plain));
    let old: fleet_core::model::Worktree = serde_json::from_str(&json(&plain)).unwrap();
    assert_eq!(old.label, None);
    assert_eq!(old.created_by, None);
    assert_eq!(old.title(), "fleet/fern-a1b2");

    // The row and upsert event carry the label and attribution.
    let labelled = fleet_core::model::Worktree {
        label: fleet_core::WorktreeLabel::parse(" Fix login ").unwrap(),
        created_by: Some(fleet_core::model::WorktreeCreation {
            via: fleet_core::model::CreatedVia::Delegate,
            kind: fleet_core::model::CreationKind::Create,
            client: None,
            session: Some(session_id()),
            worktree: Some(worktree_id()),
            agent: false,
            reused_from: None,
            reused_branch: None,
        }),
        ..attached_worktree()
    };
    assert!(
        json(&labelled).contains(r#""label":"Fix login""#),
        "{}",
        json(&labelled)
    );
    assert_eq!(
        serde_json::to_value(labelled.created_by.as_ref().unwrap()).unwrap(),
        serde_json::json!({
            "via": "delegate",
            "kind": "create",
            "session": session_id(),
            "worktree": worktree_id(),
        })
    );
    assert_eq!(labelled.title(), "Fix login");
    round_trip(&labelled);
    let event = EventBody::WorktreeUpserted(labelled);
    assert!(
        json(&event).contains(r#""label":"Fix login""#),
        "{}",
        json(&event)
    );
    round_trip(&event);
}

#[test]
fn project_and_worktree_ranks_are_optional_and_old_structs_ignore_them() {
    use std::path::PathBuf;

    #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
    struct ProjectBeforeRank {
        id: fleet_core::ProjectId,
        slug: fleet_core::Slug,
        name: String,
        source: fleet_core::model::ProjectSource,
        mirror_path: PathBuf,
        default_branch: String,
        #[serde(default)]
        local_repo: Option<PathBuf>,
        #[serde(default)]
        state: fleet_core::model::ProjectState,
        created_at: fleet_core::Timestamp,
    }

    #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
    struct WorktreeBeforeRank {
        id: fleet_core::WorktreeId,
        project_id: fleet_core::ProjectId,
        slug: fleet_core::Slug,
        branch: String,
        base_ref: String,
        path: PathBuf,
        state: fleet_core::model::WorktreeState,
        created_at: fleet_core::Timestamp,
        #[serde(default)]
        origin: fleet_core::model::WorktreeOrigin,
        label: Option<String>,
    }

    let plain_project = project();
    let plain_project_json = serde_json::to_value(&plain_project).unwrap();
    assert!(plain_project_json.get("rank").is_none());
    let old_project: fleet_core::model::Project =
        serde_json::from_value(plain_project_json).unwrap();
    assert_eq!(old_project, plain_project);

    let ranked_project = fleet_core::model::Project {
        rank: Some(-17),
        ..project()
    };
    let ranked_project_json = serde_json::to_value(&ranked_project).unwrap();
    assert_eq!(ranked_project_json["rank"], -17);
    let previous_project: ProjectBeforeRank = serde_json::from_value(ranked_project_json).unwrap();
    assert_eq!(previous_project.id, ranked_project.id);
    assert_eq!(previous_project.slug, ranked_project.slug);
    assert_eq!(previous_project.name, ranked_project.name.as_str());
    assert_eq!(previous_project.source, ranked_project.source);
    assert_eq!(previous_project.mirror_path, ranked_project.mirror_path);
    assert_eq!(
        previous_project.default_branch,
        ranked_project.default_branch.as_str()
    );
    assert_eq!(previous_project.local_repo, ranked_project.local_repo);
    assert_eq!(previous_project.state, ranked_project.state);
    assert_eq!(previous_project.created_at, ranked_project.created_at);
    round_trip(&ranked_project);

    let plain_worktree = worktree();
    let plain_worktree_json = serde_json::to_value(&plain_worktree).unwrap();
    assert!(plain_worktree_json.get("rank").is_none());
    let old_worktree: fleet_core::model::Worktree =
        serde_json::from_value(plain_worktree_json).unwrap();
    assert_eq!(old_worktree, plain_worktree);

    let ranked_worktree = fleet_core::model::Worktree {
        rank: Some(29),
        ..attached_worktree()
    };
    let ranked_worktree_json = serde_json::to_value(&ranked_worktree).unwrap();
    assert_eq!(ranked_worktree_json["rank"], 29);
    let previous_worktree: WorktreeBeforeRank =
        serde_json::from_value(ranked_worktree_json).unwrap();
    assert_eq!(previous_worktree.id, ranked_worktree.id);
    assert_eq!(previous_worktree.project_id, ranked_worktree.project_id);
    assert_eq!(previous_worktree.slug, ranked_worktree.slug);
    assert_eq!(previous_worktree.branch, ranked_worktree.branch.as_str());
    assert_eq!(
        previous_worktree.base_ref,
        ranked_worktree.base_ref.as_str()
    );
    assert_eq!(previous_worktree.path, ranked_worktree.path);
    assert_eq!(previous_worktree.state, ranked_worktree.state);
    assert_eq!(previous_worktree.created_at, ranked_worktree.created_at);
    assert_eq!(previous_worktree.origin, ranked_worktree.origin);
    assert_eq!(previous_worktree.label, None);
    round_trip(&ranked_worktree);
}

#[test]
fn worktree_groups_are_optional_additions_old_shapes_decode_and_old_structs_ignore_them() {
    use std::path::PathBuf;

    #[derive(Debug, serde::Deserialize)]
    struct WorktreeBeforeGroups {
        id: fleet_core::WorktreeId,
        project_id: fleet_core::ProjectId,
        path: PathBuf,
        #[serde(default)]
        label: Option<String>,
    }

    // An ungrouped row encodes as before, and a pre-groups row decodes with
    // no group.
    let plain = worktree();
    let plain_json = serde_json::to_value(&plain).unwrap();
    assert!(plain_json.get("group").is_none(), "{plain_json}");
    let old: fleet_core::model::Worktree = serde_json::from_value(plain_json).unwrap();
    assert_eq!(old.group, None);

    // A grouped row carries the id; a client from before groups ignores it.
    let grouped = fleet_core::model::Worktree {
        group: Some(group_id()),
        ..attached_worktree()
    };
    let grouped_json = serde_json::to_value(&grouped).unwrap();
    assert_eq!(grouped_json["group"], serde_json::json!(group_id()));
    let previous: WorktreeBeforeGroups = serde_json::from_value(grouped_json).unwrap();
    assert_eq!(previous.id, grouped.id);
    assert_eq!(previous.project_id, grouped.project_id);
    assert_eq!(previous.path, grouped.path);
    assert_eq!(previous.label, None);
    round_trip(&grouped);
    round_trip(&EventBody::WorktreeUpserted(grouped));

    // `create_worktree` without a group encodes exactly as an older client
    // sends it, and an older client's request (no `group`) decodes.
    let create = RequestBody::CreateWorktree {
        project: project_id(),
        slug: None,
        base_ref: None,
        branch: None,
        group: None,
    };
    let create_json = serde_json::to_value(&create).unwrap();
    assert!(
        create_json["params"].get("group").is_none(),
        "{create_json}"
    );
    let legacy: RequestBody = serde_json::from_value(serde_json::json!({
        "method": "create_worktree",
        "params": {"project": project_id()},
    }))
    .unwrap();
    assert_eq!(legacy, create);

    // `set_worktree_group` requires `group` on the wire: omitting it never
    // ungroups. `null` ungroups.
    let missing = serde_json::from_value::<RequestBody>(serde_json::json!({
        "method": "set_worktree_group",
        "params": {"worktree": worktree_id()},
    }));
    assert!(missing.is_err(), "{missing:?}");
    let ungroup: RequestBody = serde_json::from_value(serde_json::json!({
        "method": "set_worktree_group",
        "params": {"worktree": worktree_id(), "group": null},
    }))
    .unwrap();
    assert_eq!(
        ungroup,
        RequestBody::SetWorktreeGroup {
            worktree: worktree_id(),
            group: None,
            position: None,
        }
    );

    // The group record: `retain` and `rank` are omitted at their defaults,
    // and a color newer than this build reads as unknown instead of failing.
    let fresh = fleet_core::WorktreeGroup {
        retain: false,
        rank: None,
        ..worktree_group()
    };
    let fresh_json = serde_json::to_value(&fresh).unwrap();
    assert!(fresh_json.get("retain").is_none(), "{fresh_json}");
    assert!(fresh_json.get("rank").is_none(), "{fresh_json}");
    assert_eq!(fresh_json["color"], "categorical_2");
    let mut newer = fresh_json;
    newer["color"] = serde_json::json!("categorical_9");
    let decoded: fleet_core::WorktreeGroup = serde_json::from_value(newer).unwrap();
    assert_eq!(decoded.color, fleet_core::GroupColor::Unknown);

    // Both events filter under the worktrees topic and by project.
    for event in [
        EventBody::WorktreeGroupUpserted(worktree_group()),
        EventBody::WorktreeGroupRemoved {
            id: group_id(),
            project: project_id(),
        },
    ] {
        let mut filter = SubscriptionFilter::default();
        assert!(filter.matches(&event));
        filter.topics.worktrees = false;
        assert!(!filter.matches(&event));
        let other = SubscriptionFilter {
            projects: vec![fleet_core::ProjectId::new()],
            ..SubscriptionFilter::default()
        };
        assert!(!other.matches(&event));
        round_trip(&event);
    }
}

#[test]
fn session_settings_tell_absent_from_null_from_a_value_in_both_codecs() {
    let id = session_id();
    let body = |model, reasoning_effort, permission_mode| RequestBody::UpdateSessionSettings {
        speed: None,
        handoff: None,
        id,
        model,
        reasoning_effort,
        permission_mode,
    };
    // Absent leaves a field alone, `null` resets it, a string sets it.
    for (value, wire) in [
        (
            body(Change::Keep, Change::Keep, None),
            r#"{"id":"ses_0000000000000000000000030c"}"#,
        ),
        (
            body(Change::Reset, Change::Set("high".into()), None),
            r#"{"id":"ses_0000000000000000000000030c","model":null,"reasoning_effort":"high"}"#,
        ),
        (
            body(Change::Set("opus".into()), Change::Keep, None),
            r#"{"id":"ses_0000000000000000000000030c","model":"opus"}"#,
        ),
        (
            body(
                Change::Keep,
                Change::Keep,
                Some(fleet_core::model::PermissionMode::AcceptEdits),
            ),
            r#"{"id":"ses_0000000000000000000000030c","permission_mode":"accept_edits"}"#,
        ),
    ] {
        assert!(json(&value).contains(wire), "{}", json(&value));
        round_trip(&value);
        let parsed: RequestBody = serde_json::from_str(&format!(
            r#"{{"method":"update_session_settings","params":{wire}}}"#
        ))
        .unwrap();
        assert_eq!(parsed, value);
    }
}

#[test]
fn add_project_seed_is_an_optional_addition_in_both_codecs() {
    let body = |seed_from| RequestBody::AddProject {
        name: None,
        source: fleet_core::model::ProjectSource::Remote {
            url: "https://example.com/o/r.git".into(),
        },
        default_branch: None,
        background: true,
        seed_from,
    };
    // Absent from the wire when there is none, so an older daemon sees the
    // request it always did.
    let plain = body(None);
    assert!(!json(&plain).contains("seed_from"), "{}", json(&plain));
    round_trip(&plain);
    // And a request from before the field decodes with none.
    let old: RequestBody = serde_json::from_str(
        r#"{"method":"add_project","params":{"source":{"kind":"remote","url":"u"}}}"#,
    )
    .unwrap();
    assert!(matches!(
        old,
        RequestBody::AddProject {
            seed_from: None,
            background: false,
            ..
        }
    ));
    let seeded = body(Some("/Users/me/code/r".into()));
    assert!(
        json(&seeded).contains(r#""seed_from":"/Users/me/code/r""#),
        "{}",
        json(&seeded)
    );
    round_trip(&seeded);
    // A daemon advertises that it honours the field.
    assert!(
        Manifest::current().has_feature(fleet_protocol::handshake::feature::ADD_PROJECT_SEED_FROM)
    );
}

#[test]
fn retry_project_branch_is_an_optional_addition_in_both_codecs() {
    let id = fleet_core::ProjectId::new();
    let plain = RequestBody::RetryProject {
        id,
        default_branch: None,
    };
    // Absent from the wire when there is none, and a request from before the
    // field decodes with none.
    assert!(!json(&plain).contains("default_branch"), "{}", json(&plain));
    round_trip(&plain);
    let old: RequestBody = serde_json::from_str(&json(&plain)).unwrap();
    assert_eq!(old, plain);
    let corrected = RequestBody::RetryProject {
        id,
        default_branch: Some("develop".into()),
    };
    assert!(
        json(&corrected).contains(r#""default_branch":"develop""#),
        "{}",
        json(&corrected)
    );
    round_trip(&corrected);
    assert!(
        Manifest::current()
            .has_feature(fleet_protocol::handshake::feature::RETRY_PROJECT_DEFAULT_BRANCH)
    );
}

#[test]
fn project_state_and_session_effort_are_optional_additions() {
    // A project or session from before the fields decodes with their
    // defaults, and the defaults are not written.
    let ready = project();
    let ready = fleet_core::model::Project {
        state: fleet_core::model::ProjectState::Ready,
        ..ready
    };
    assert!(!json(&ready).contains("state"), "{}", json(&ready));
    let old: fleet_core::model::Project = serde_json::from_str(&json(&ready)).unwrap();
    assert!(old.is_ready());
    let preparing = project();
    assert!(json(&preparing).contains(r#""state":{"state":"preparing","step":"cloning"}"#));
    // A state newer than this build reads as `unknown`, not as an error, so
    // an older client still shows the project (as not ready).
    let future = json(&preparing).replace(
        r#""state":{"state":"preparing","step":"cloning"}"#,
        r#""state":{"state":"quarantined","why":"x"}"#,
    );
    let read: fleet_core::model::Project = serde_json::from_str(&future).unwrap();
    assert_eq!(read.state, fleet_core::model::ProjectState::Unknown);
    assert!(!read.is_ready());
    // A step newer than this build reads as `other`, not as an error.
    let newer = json(&preparing).replace("cloning", "warming_caches");
    let read: fleet_core::model::Project = serde_json::from_str(&newer).unwrap();
    assert_eq!(
        read.state,
        fleet_core::model::ProjectState::Preparing {
            step: fleet_core::model::PrepareStep::Other,
            note: None,
        }
    );
    // A note rides on the state when there is one, and only then.
    let mut noted = project();
    noted.state = fleet_core::model::ProjectState::Preparing {
        step: fleet_core::model::PrepareStep::Seeding,
        note: Some("cloning from the network".into()),
    };
    assert!(json(&noted).contains(r#""step":"seeding","note":"cloning from the network""#));
    round_trip(&noted);
    assert!(!json(&preparing).contains("note"), "{}", json(&preparing));
    let mut plain = session();
    plain.reasoning_effort = None;
    assert!(!json(&plain).contains("reasoning_effort"));
    assert!(json(&session()).contains(r#""reasoning_effort":"high""#));
}

// ---- auth ------------------------------------------------------------------

#[test]
fn hmac_proof_verifies_and_rejects_mismatches() {
    let token = b"s3cret-token";
    let nonce = Nonce::random();
    let proof = auth_proof(token, nonce.as_bytes());
    assert!(verify_proof(token, nonce.as_bytes(), &proof));
    assert!(!verify_proof(b"other-token", nonce.as_bytes(), &proof));
    assert!(!verify_proof(token, Nonce::random().as_bytes(), &proof));
    let mut flipped = proof;
    flipped[31] ^= 1;
    assert!(!verify_proof(token, nonce.as_bytes(), &flipped));
    assert!(!verify_proof(token, nonce.as_bytes(), &proof[..31]));
    assert!(!verify_proof(token, nonce.as_bytes(), &[]));
    assert!(Proof(proof).verify(token, &nonce));
    assert_eq!(Proof::compute(token, &nonce), Proof(proof));
}

#[test]
fn hmac_matches_rfc4231_test_case_2() {
    // RFC 4231 test case 2: key "Jefe", data "what do ya want for nothing?".
    let proof = auth_proof(b"Jefe", b"what do ya want for nothing?");
    assert_eq!(
        HEXLOWER.encode(&proof),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
}

#[test]
fn nonces_are_random_hex_and_reject_bad_input() {
    assert_ne!(Nonce::random(), Nonce::random());
    let n = Nonce::random();
    let text = json(&n);
    assert_eq!(text.len(), 64 + 2);
    assert_eq!(serde_json::from_str::<Nonce>(&text).unwrap(), n);
    for bad in [
        r#""abc""#,
        &format!("\"{}\"", "zz".repeat(32)),
        &format!("\"{}\"", "00".repeat(33)),
        "7",
    ] {
        assert!(serde_json::from_str::<Nonce>(bad).is_err(), "{bad}");
    }
}

// ---- golden wire snapshots ---------------------------------------------------

#[test]
fn subscribed_create_announces_the_route_before_the_reply() {
    let message = ServerMessage::CreateSubscriptionReady(CreateSubscriptionReady {
        request: 38,
        session: session_id(),
        sub: SubscriptionId(5),
        cursor: Cursor {
            epoch: Epoch(3),
            seq: 17,
        },
    });
    assert_eq!(
        serde_json::to_value(&message).unwrap(),
        serde_json::json!({
            "type": "create_subscription_ready",
            "data": {
                "request": 38,
                "session": "ses_0000000000000000000000030c",
                "sub": 5,
                "cursor": {"epoch": 3, "seq": 17}
            }
        })
    );
    round_trip(&message);
}

#[test]
fn golden_json_handshake() {
    let hello = ClientMessage::Hello(Hello {
        protocol: ProtocolRange { min: 1, max: 1 },
        codec: Codec::MessagePack,
        client: ClientInfo {
            kind: ClientKind::Gui,
            name: "fleet-gui".into(),
            version: "0.1.0".into(),
        },
        features: Vec::new(),
        client_nonce: None,
        session: None,
    });
    insta::assert_snapshot!("hello", json(&hello));
    insta::assert_snapshot!(
        "challenge",
        json(&ServerMessage::Challenge(Challenge {
            nonce: fixed_nonce(),
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: None,
            instance_id: None,
            server_proof: None,
            session_server_proof: None,
            remote_server_proof: None,
        }))
    );
    insta::assert_snapshot!(
        "auth",
        json(&ClientMessage::Auth(Auth {
            proof: Proof(auth_proof(b"token", fixed_nonce().as_bytes())),
            session: None,
            remote: None,
        }))
    );
    // Sorted, one name per line: changes that add different names merge cleanly.
    let mut manifest = Manifest::current();
    manifest.methods.sort_unstable();
    manifest.events.sort_unstable();
    manifest.features.sort_unstable();
    let welcome = ServerMessage::Welcome(Welcome {
        protocol: 1,
        epoch: Epoch(3),
        daemon: daemon_info(),
        manifest,
    });
    insta::assert_snapshot!("welcome", serde_json::to_string_pretty(&welcome).unwrap());
}

#[test]
fn golden_json_requests() {
    let reqs = all_requests();
    // Keep existing request ids stable as new methods are inserted into the
    // method-order fixture. The newly added Canopy methods use fresh ids.
    let is_existing_canopy_method = |body: &RequestBody| {
        matches!(
            body,
            RequestBody::GetCanopyAccount
                | RequestBody::StartCanopySignIn
                | RequestBody::WaitCanopySignIn { .. }
                | RequestBody::FinishCanopySignIn { .. }
                | RequestBody::CancelCanopySignIn { .. }
                | RequestBody::CanopySignOut(_)
        )
    };
    let existing_canopy_count = reqs
        .iter()
        .filter(|body| is_existing_canopy_method(body))
        .count();
    let fresh_canopy_count = reqs
        .iter()
        .filter(|body| {
            matches!(
                body,
                RequestBody::SetCanopyTelemetry { .. }
                    | RequestBody::SetCanopyIngest { .. }
                    | RequestBody::OpenCanopyWeb { .. }
            )
        })
        .count();
    let remote_count = reqs
        .iter()
        .filter(|body| {
            matches!(
                body,
                RequestBody::GetRemoteControl
                    | RequestBody::GetRemoteMessaging
                    | RequestBody::SetRemoteMessaging(_)
                    | RequestBody::SetRemoteControl { .. }
                    | RequestBody::DecideRemotePairing { .. }
                    | RequestBody::RemoveRemoteDevice { .. }
                    | RequestBody::DisconnectRemoteSession { .. }
                    | RequestBody::OpenRemotePairing
                    | RequestBody::CloseRemotePairing
            )
        })
        .count();
    // Worktree group methods take ids after every earlier request, so adding
    // them moves no existing line.
    let is_group_method = |body: &RequestBody| {
        matches!(
            body,
            RequestBody::ListWorktreeGroups { .. }
                | RequestBody::SetWorktreeGroup { .. }
                | RequestBody::UpdateWorktreeGroup { .. }
                | RequestBody::RemoveWorktreeGroup { .. }
                | RequestBody::MoveWorktreeGroup { .. }
        )
    };
    let group_count = reqs.iter().filter(|body| is_group_method(body)).count();
    let is_repair_method = |body: &RequestBody| {
        matches!(
            body,
            RequestBody::ForkFreshHistory { .. }
                | RequestBody::PreviewDispatchRepair { .. }
                | RequestBody::RepairDispatch { .. }
                | RequestBody::GetDispatchRepairOutcome { .. }
        )
    };
    let repair_count = reqs.iter().filter(|body| is_repair_method(body)).count();
    let mut existing_id = 0_u64;
    // The Remote Control methods are appended at the end and also get fresh
    // ids so the earlier method ids stay stable.
    let mut canopy_id = u64::try_from(
        reqs.len() - 21 - fresh_canopy_count - group_count - remote_count - repair_count,
    )
    .unwrap();
    let refresh_canopy_id = canopy_id + u64::try_from(existing_canopy_count).unwrap();
    let set_telemetry_id = refresh_canopy_id + 1;
    let set_ingest_id = set_telemetry_id + 1;
    let mut group_id = set_ingest_id + 1;
    // After the group methods, so adding it moves no existing line.
    let open_canopy_id = group_id + u64::try_from(group_count).unwrap();
    // New usage reads follow all existing ids, without renumbering history.
    let token_usage_id = open_canopy_id + 1;
    let mut repair_id = token_usage_id + 6;
    let acp_binding_id = repair_id + u64::try_from(repair_count).unwrap();
    let lines: Vec<String> = reqs
        .into_iter()
        .map(|body| {
            let id = if matches!(&body, RequestBody::RunTool { .. }) {
                acp_binding_id + 5
            } else if matches!(&body, RequestBody::ListSessionMcpServers) {
                acp_binding_id + 6
            } else if matches!(&body, RequestBody::GetRemoteMessaging) {
                acp_binding_id + 7
            } else if matches!(&body, RequestBody::SetRemoteMessaging(_)) {
                acp_binding_id + 8
            } else if matches!(&body, RequestBody::BackgroundJob { .. }) {
                acp_binding_id + 9
            } else if matches!(&body, RequestBody::CallSessionMcpTool(_)) {
                acp_binding_id + 10
            } else if matches!(&body, RequestBody::GithubPrView { .. }) {
                acp_binding_id + 11
            } else if matches!(&body, RequestBody::DismissPlan { .. }) {
                acp_binding_id + 12
            } else if matches!(&body, RequestBody::ListExtensionApprovals { .. }) {
                acp_binding_id + 13
            } else if matches!(&body, RequestBody::EditExtensionApproval { .. }) {
                acp_binding_id + 14
            } else if matches!(&body, RequestBody::CopyStore) {
                acp_binding_id + 15
            } else if matches!(&body, RequestBody::RunExtension(_)) {
                acp_binding_id + 16
            } else if matches!(&body, RequestBody::BackgroundCommand(_)) {
                acp_binding_id + 17
            } else if matches!(&body, RequestBody::GetSessionUsage { .. }) {
                token_usage_id
            } else if matches!(&body, RequestBody::RefreshCanopyAccount) {
                refresh_canopy_id
            } else if matches!(&body, RequestBody::SetCanopyTelemetry { .. }) {
                set_telemetry_id
            } else if matches!(&body, RequestBody::SetCanopyIngest { .. }) {
                set_ingest_id
            } else if is_group_method(&body) {
                let id = group_id;
                group_id += 1;
                id
            } else if matches!(&body, RequestBody::OpenCanopyWeb { .. }) {
                open_canopy_id
            } else if matches!(&body, RequestBody::OpenRemotePairing) {
                token_usage_id + 1
            } else if matches!(&body, RequestBody::CloseRemotePairing) {
                token_usage_id + 2
            } else if matches!(&body, RequestBody::ReaffirmModelChoice { .. }) {
                token_usage_id + 3
            } else if matches!(&body, RequestBody::ListDelegationDelivery { .. }) {
                token_usage_id + 4
            } else if matches!(&body, RequestBody::RepairCompactionMarker { .. }) {
                token_usage_id + 5
            } else if is_repair_method(&body) {
                let id = repair_id;
                repair_id += 1;
                id
            } else if matches!(&body, RequestBody::RepairAcpBinding { .. }) {
                acp_binding_id
            } else if matches!(&body, RequestBody::AcpFences { .. }) {
                acp_binding_id + 1
            } else if matches!(&body, RequestBody::CreateSessionWithTurn(_)) {
                acp_binding_id + 2
            } else if matches!(&body, RequestBody::CreateSessionWithTurnAndSubscribe(_)) {
                acp_binding_id + 3
            } else if matches!(&body, RequestBody::DiscardStagedUploads { .. }) {
                acp_binding_id + 4
            } else if is_existing_canopy_method(&body) {
                let id = canopy_id;
                canopy_id += 1;
                id
            } else {
                let id = existing_id;
                existing_id += 1;
                id
            };
            json(&ClientMessage::Request(Request::new(id, body)))
        })
        .collect();
    insta::assert_snapshot!("requests", lines.join("\n"));
}

#[test]
fn canopy_turn_signal_preference_is_optional_and_defaults_to_canopy_on() {
    use fleet_core::canopy::CanopyTelemetry;

    let default = CanopyTelemetry::default();
    assert_eq!(json(&default), r#"{"organizations":[]}"#);
    let old_shape: CanopyTelemetry = serde_json::from_str(r#"{"organizations":[]}"#).unwrap();
    assert_eq!(old_shape.turn_signal, None);

    let off = CanopyTelemetry {
        turn_signal: Some(false),
        ingest: None,
        ..CanopyTelemetry::default()
    };
    assert_eq!(json(&off), r#"{"organizations":[],"turn_signal":false}"#);
}

#[test]
fn canopy_signal_counters_are_namespaced_optional_and_old_statuses_decode() {
    let old_shape: DaemonCounters = serde_json::from_str(r#"{"connections":5}"#).unwrap();
    assert_eq!(old_shape.connections, 5);
    assert_eq!(old_shape.canopy_signals_sent, 0);
    assert_eq!(old_shape.canopy_signals_dropped, 0);
    assert_eq!(old_shape.canopy_signals_failed, 0);
    assert_eq!(old_shape.canopy_signals_rate_limited, 0);
    assert_eq!(old_shape.canopy_ingest_sent, 0);
    assert_eq!(old_shape.canopy_ingest_dropped, 0);
    assert_eq!(old_shape.canopy_ingest_failed, 0);

    let defaults = serde_json::to_value(DaemonCounters::default()).unwrap();
    for key in [
        "canopy.signals_sent",
        "canopy.signals_dropped",
        "canopy.signals_failed",
        "canopy.signals_rate_limited",
        "canopy.ingest_sent",
        "canopy.ingest_dropped",
        "canopy.ingest_failed",
    ] {
        assert!(defaults.get(key).is_none(), "{key} must be omitted at zero");
    }

    let counters = DaemonCounters {
        canopy_signals_sent: 1,
        canopy_signals_dropped: 2,
        canopy_signals_failed: 3,
        canopy_signals_rate_limited: 4,
        canopy_ingest_sent: 5,
        canopy_ingest_dropped: 6,
        canopy_ingest_failed: 7,
        ..DaemonCounters::default()
    };
    let value = serde_json::to_value(counters).unwrap();
    assert_eq!(value["canopy.signals_sent"], 1);
    assert_eq!(value["canopy.signals_dropped"], 2);
    assert_eq!(value["canopy.signals_failed"], 3);
    assert_eq!(value["canopy.signals_rate_limited"], 4);
    assert_eq!(value["canopy.ingest_sent"], 5);
    assert_eq!(value["canopy.ingest_dropped"], 6);
    assert_eq!(value["canopy.ingest_failed"], 7);
}

#[test]
fn select_catalog_keeps_the_second_select_on_the_advertising_route() {
    use fleet_protocol::response::RoutedCatalogs;
    use serde_json::json;

    let endpoint = fleet_core::EndpointId::new();
    let catalog = json!({
        "default_endpoint": endpoint,
        "routes": [{
            "endpoint": endpoint,
            "reasoning_effort": false,
            "select_options": [{
                "id": "compaction_model", "name": "Compaction model",
                "values": [{"id": "route-model", "name": "Route model"}]
            }]
        }]
    });
    let decoded: RoutedCatalogs = serde_json::from_value(catalog.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), catalog);
}

/// Puts a key into the address of each sample that has the shared project or plugin.
/// An answer with no such sample is not checked here: give a new one that sample.
#[test]
fn no_answer_and_no_event_shows_a_key() {
    fn check<T: Serialize + DeserializeOwned>(bodies: Vec<T>, hide: fn(&mut T)) -> usize {
        let key = "https://made-up-key@h/r";
        let path = r#""kind":"path","path":"/src/agent-plugins/plugins/ud-perf""#;
        let git = format!(r#""kind":"git","url":"{key}""#);
        let mut found = 0;
        for body in bodies {
            let text = serde_json::to_string(&body).unwrap().replace(path, &git);
            let text = text.replace("https://example.com/demo.git", key);
            if !text.contains(key) {
                continue;
            }
            found += 1;
            let mut body: T = serde_json::from_str(&text).unwrap();
            hide(&mut body);
            assert!(
                !serde_json::to_string(&body).unwrap().contains(key),
                "{text}"
            );
        }
        found
    }
    assert_eq!(check(all_responses(), ResponseBody::hide_keys), 7);
    assert_eq!(check(all_events(), EventBody::hide_keys), 1);
}

#[test]
fn golden_json_responses() {
    let lines: Vec<String> = all_server_messages()
        .iter()
        .filter(|m| matches!(m, ServerMessage::Response(_)))
        .map(json)
        .collect();
    insta::assert_snapshot!("responses", lines.join("\n"));
}

#[test]
fn legacy_delegations_reader_accepts_overdue_in_both_codecs() {
    #[derive(Deserialize, Serialize)]
    #[serde(tag = "type", content = "data", rename_all = "snake_case")]
    enum LegacyResponse {
        Delegations(Page<fleet_core::model::Delegation>),
    }

    let response = all_responses()
        .into_iter()
        .find(|response| matches!(response, ResponseBody::Delegations(_)))
        .unwrap();
    let ResponseBody::Delegations(page) = &response else {
        unreachable!();
    };
    let row = &page.items[0];
    assert!(row.notice_overdue.is_some());
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &response).unwrap();
        let LegacyResponse::Delegations(decoded) = frame.decode_message().unwrap();
        assert_eq!(decoded.items, vec![row.delegation.clone()], "{codec:?}");

        let frame = Frame::encode_message(codec, &LegacyResponse::Delegations(decoded)).unwrap();
        let ResponseBody::Delegations(decoded) = frame.decode_message().unwrap() else {
            panic!("expected delegations");
        };
        assert_eq!(
            decoded.items,
            vec![DelegationRow::from(row.delegation.clone())]
        );
    }
}

#[test]
fn delegation_delivery_outcomes_wire_contract() {
    let request = all_requests()
        .into_iter()
        .find(|body| matches!(body, RequestBody::ListDelegationDelivery { .. }))
        .unwrap();
    round_trip(&request);
    assert_eq!(
        serde_json::to_value(&request).unwrap()["method"],
        "list_delegation_delivery"
    );
    let response = all_responses()
        .into_iter()
        .find(|body| matches!(body, ResponseBody::DelegationDelivery(_)))
        .unwrap();
    round_trip(&response);
    let wire = serde_json::to_value(&response).unwrap();
    assert_eq!(wire["type"], "delegation_delivery");
    let row = &wire["data"]["items"][0];
    assert_eq!(row["outcome"], "delivery_unresolved");
    assert_eq!(row["generation"], 7);
    assert_ne!(row["child"], row["parent"]);
}

#[test]
fn messaging_accepts_distinct_unknown_channels_only_in_settings() {
    use fleet_core::remote::MessagingChannel::{self, Discord, Slack, Telegram};

    let response = serde_json::json!({"type":"remote_messaging", "data":{
        "master":true, "channels":{
            "webhook":{"enabled":true, "worktree":worktree_id(), "extra":1},
            "other":{"model":"small", "options":{"mode":"quiet"}}
        }
    }});
    let request = serde_json::json!({"method":"set_remote_messaging", "params":{
        "scope":"channel", "channel":"webhook", "enabled":true
    }});
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &response).unwrap();
        let ResponseBody::RemoteMessaging(settings) = frame.decode_message().unwrap() else {
            panic!("expected messaging settings")
        };
        assert_eq!(settings.channels.len(), 5);
        assert!(settings.channels["webhook"].enabled);
        assert_eq!(settings.channels["other"].model.as_deref(), Some("small"));
        assert!(
            settings.channels["webhook"].extra.get("extra") == Some(&serde_json::json!(1)),
            "expected webhook field"
        );
        assert_eq!(settings.channels["other"].extra["options"]["mode"], "quiet");
        for channel in [Slack, Telegram, Discord] {
            assert!(!settings.active(channel));
        }
        for name in ["webhook", "other"] {
            let frame = Frame::encode_message(codec, &name).unwrap();
            assert!(frame.decode_message::<MessagingChannel>().is_err());
        }
        let body = ResponseBody::RemoteMessaging(settings);
        let frame = Frame::encode_message(codec, &body).unwrap();
        assert_eq!(frame.decode_message::<ResponseBody>().unwrap(), body);
        let frame = Frame::encode_message(codec, &request).unwrap();
        assert!(frame.decode_message::<RequestBody>().is_err());
    }
}

#[test]
fn messaging_distinguishes_absent_null_and_value_in_both_codecs() {
    use fleet_core::remote::{MessagingChange, MessagingChannel};

    for (worktree, model, fields) in [
        (Change::Keep, Change::Keep, ""),
        (
            Change::Reset,
            Change::Reset,
            r#","worktree":null,"model":null"#,
        ),
        (
            Change::Set(worktree_id()),
            Change::Set("small".into()),
            r#","worktree":"wt_00000000000000000000000208","model":"small""#,
        ),
    ] {
        let body = RequestBody::SetRemoteMessaging(MessagingChange::Channel {
            channel: MessagingChannel::Slack,
            enabled: None,
            worktree,
            model,
        });
        let wire = format!(
            r#"{{"method":"set_remote_messaging","params":{{"scope":"channel","channel":"slack"{fields}}}}}"#
        );
        assert_eq!(json(&body), wire);
        round_trip(&body);
    }
}

#[test]
fn remote_control_wire_shape_is_golden() {
    assert_eq!(
        json(&remote_control()),
        r#"{"enabled":true,"name":"demo host (fleet)","state":{"kind":"error","reason":"storage_unavailable","detail":"OS keychain unavailable"},"devices":[{"device":"device_1","name":"Canopy browser","platform":"darwin","kind":"browser","paired_at":1700000000000}],"sessions":[{"session":"session_1","device":"device_1","name":"Canopy browser","kind":"browser","started_at":1700000000000}],"pairing":{"pending":[{"request":"pairing_1","controller_name":"Canopy hosted agent","kind":"hosted","code":"123456","expires_at":1700000180000}]}}"#
    );
}

#[test]
fn remote_pairing_link_wire_and_redacted_debug_are_golden() {
    let link = remote_pairing_link();
    assert_eq!(
        json(&ResponseBody::RemotePairingLink(link.clone())),
        r#"{"type":"remote_pairing_link","data":{"link":"https://canopy.example/portal/pair#device=fixture-device&secret=fixture-secret","expires_at":1700000600000}}"#
    );
    assert_eq!(
        format!("{link:?}"),
        "RemotePairingLink { link: \"<redacted>\", expires_at: Timestamp(1700000600000) }"
    );
    assert!(!format!("{:?}", ResponseBody::RemotePairingLink(link)).contains("fixture-secret"));
    assert_eq!(
        json(&RequestBody::OpenRemotePairing),
        r#"{"method":"open_remote_pairing"}"#
    );
    assert_eq!(
        json(&RequestBody::CloseRemotePairing),
        r#"{"method":"close_remote_pairing"}"#
    );
}

#[test]
fn remote_control_optional_settings_default_to_none() {
    assert_eq!(
        serde_json::from_str::<RequestBody>(r#"{"method":"set_remote_control","params":{}}"#)
            .unwrap(),
        RequestBody::SetRemoteControl {
            enabled: None,
            name: None,
        }
    );
}

#[test]
fn golden_json_events() {
    let lines: Vec<String> = all_server_messages()
        .iter()
        .filter(|m| matches!(m, ServerMessage::Event(_) | ServerMessage::Goodbye { .. }))
        .map(json)
        .collect();
    insta::assert_snapshot!("events", lines.join("\n"));
}

#[test]
fn golden_json_deltas_and_meta() {
    insta::assert_snapshot!("deltas", json(&ServerMessage::Deltas(delta_batch())));
    let (id, force) = (project_id(), false);
    let create = ClientMessage::Request(
        Request::new(3, RequestBody::RemoveProject { id, force }).with_meta(RequestMeta {
            idempotency_key: Some("k-1".into()),
            deadline_ms: Some(2_500),
            trace_id: None,
            ..RequestMeta::default()
        }),
    );
    insta::assert_snapshot!("request_meta", json(&create));
}

#[test]
fn golden_msgpack_bytes() {
    let mut out = Vec::new();
    for msg in [
        ClientMessage::LeaseRenew,
        ClientMessage::Request(Request::new(7, RequestBody::Ping)),
        ClientMessage::Request(Request::new(
            8,
            RequestBody::GetSession { id: session_id() },
        )),
    ] {
        let mut buf = BytesMut::new();
        encode_message_into(&mut buf, Codec::MessagePack, &msg, MAX_FRAME_LEN).unwrap();
        out.push(HEXLOWER.encode(&buf));
    }
    insta::assert_snapshot!("msgpack_frames", out.join("\n"));
}

// ---- compatibility policy --------------------------------------------------

fn frame_of(codec: Codec, payload: &[u8]) -> BytesMut {
    let mut wire = BytesMut::new();
    FrameCodec::new()
        .encode(
            Frame::new(codec, bytes::Bytes::copy_from_slice(payload)),
            &mut wire,
        )
        .unwrap();
    wire
}

/// Decodes one frame that is expected to be well-framed but undecodable.
fn failure_of<In, Out>(
    codec: MessageCodec<In, Out>,
    codec_tag: Codec,
    payload: &[u8],
) -> DecodeFailure
where
    In: serde::de::DeserializeOwned + std::fmt::Debug,
{
    let mut codec = codec;
    let mut wire = frame_of(codec_tag, payload);
    match codec.decode(&mut wire).unwrap() {
        Some(Err(failure)) => failure,
        other => panic!("expected a decode failure, got {other:?}"),
    }
}

#[test]
fn unknown_method_salvages_id_and_method_in_both_codecs() {
    let newer = serde_json::json!({
        "type": "request",
        "data": {"id": 41, "body": {"method": "teleport_session", "params": {"to": "mars"}},
                 "meta": {"idempotency_key": "k"}}
    });
    let payloads = [
        (Codec::Json, serde_json::to_vec(&newer).unwrap()),
        (Codec::MessagePack, rmp_serde::to_vec_named(&newer).unwrap()),
    ];
    for (codec, payload) in payloads {
        let failure = failure_of(ServerCodec::new(codec), codec, &payload);
        assert_eq!(
            failure.salvage,
            Salvage::Request {
                id: 41,
                method: Some("teleport_session".into())
            },
            "{codec:?}"
        );
        let resp = failure.error_response().unwrap();
        assert_eq!(resp.id, 41);
        let err = resp.result.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unsupported);
        assert!(err.message.contains("teleport_session"), "{err}");
    }
}

#[test]
fn known_method_with_bad_params_is_invalid_request_not_unsupported() {
    let bad = br#"{"type":"request","data":{"id":9,"body":{"method":"get_session","params":{"id":"nope"}}}}"#;
    let failure = failure_of(ServerCodec::new(Codec::Json), Codec::Json, bad);
    assert_eq!(
        failure.salvage,
        Salvage::Request {
            id: 9,
            method: Some("get_session".into())
        }
    );
    let err = failure.error_response().unwrap().result.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("get_session"), "{err}");

    // No method at all: still answerable.
    let nameless = br#"{"type":"request","data":{"id":10,"body":{}}}"#;
    let failure = failure_of(ServerCodec::new(Codec::Json), Codec::Json, nameless);
    assert_eq!(
        failure.salvage,
        Salvage::Request {
            id: 10,
            method: None
        }
    );
    assert_eq!(
        failure.error_response().unwrap().result.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
}

#[test]
fn echoed_method_names_are_truncated() {
    let long = "m".repeat(10_000);
    let payload = serde_json::to_vec(&serde_json::json!({
        "type": "request", "data": {"id": 1, "body": {"method": long}}
    }))
    .unwrap();
    let failure = failure_of(ServerCodec::new(Codec::Json), Codec::Json, &payload);
    let err = failure.error_response().unwrap().result.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
    assert!(err.message.len() < 200, "{}", err.message.len());
}

#[test]
fn unsalvageable_payloads_yield_nothing() {
    for payload in [
        &br#"{"nope":1}"#[..],
        br"[1,2,3]",
        br#"{"type":"hello_v9","data":{"x":1}}"#,
        br#"{"type":"request","data":{"id":"seven","body":{"method":"ping"}}}"#,
        b"\xff\xfe not json",
    ] {
        let failure = failure_of(ServerCodec::new(Codec::Json), Codec::Json, payload);
        assert_eq!(failure.salvage, Salvage::Nothing);
        assert_eq!(failure.error_response(), None);
    }
}

#[test]
fn client_side_salvage_finds_subscription_and_response_ids() {
    // An event whose body is a variant from the future.
    let event = br#"{"type":"event","data":{"sub":5,"cursor":{"epoch":1,"seq":2},"body":{"type":"hologram","data":{}}}}"#;
    let failure = failure_of(ClientCodec::new(Codec::Json), Codec::Json, event);
    assert_eq!(failure.subscription(), Some(SubscriptionId(5)));
    assert_eq!(failure.error_response(), None);

    // Same for a delta batch with an unknown delta kind.
    let deltas = br#"{"type":"deltas","data":{"sub":6,"after":{"epoch":1,"seq":2},"items":[{"delta":{"type":"audio"}}]}}"#;
    let failure = failure_of(ClientCodec::new(Codec::Json), Codec::Json, deltas);
    assert_eq!(failure.subscription(), Some(SubscriptionId(6)));

    // A response with a body type from the future.
    let resp = br#"{"type":"response","data":{"id":12,"result":{"ok":{"type":"warp_core"}}}}"#;
    let failure = failure_of(ClientCodec::new(Codec::Json), Codec::Json, resp);
    assert_eq!(failure.salvage, Salvage::Response { id: 12 });
}

/// A client from before `Reconnect` reads its frame as a goodbye.
#[test]
fn an_older_client_reads_reconnect_as_an_unknown_goodbye() {
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum OldReason {
        Shutdown,
        LeaseExpired,
        VersionMismatch,
        Unauthorized,
        ProtocolViolation,
        SlowConsumer,
        #[serde(other)]
        Unknown,
    }
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(tag = "type", content = "data", rename_all = "snake_case")]
    enum OldMessage {
        Goodbye { reason: OldReason },
    }
    let reason = GoodbyeReason::Reconnect;
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &ServerMessage::Goodbye { reason }).unwrap();
        let read: OldMessage = frame.decode_message().unwrap();
        let reason = OldReason::Unknown;
        assert_eq!(read, OldMessage::Goodbye { reason });
    }
}

#[test]
fn leaf_enums_fall_back_to_unknown() {
    fn de<T: DeserializeOwned>(codec: Codec, tag: &str) -> T {
        let frame = Frame::encode_message(codec, &tag).unwrap();
        frame.decode_message().unwrap()
    }
    for codec in CODECS {
        assert_eq!(de::<ErrorCode>(codec, "quota_wizard"), ErrorCode::Unknown);
        assert_eq!(de::<ErrorCode>(codec, "not_found"), ErrorCode::NotFound);
        assert_eq!(
            de::<SnapshotReason>(codec, "moon_phase"),
            SnapshotReason::Unknown
        );
        assert_eq!(
            de::<GoodbyeReason>(codec, "rebooting"),
            GoodbyeReason::Unknown
        );
        assert_eq!(
            de::<SessionStateKind>(codec, "levitating"),
            SessionStateKind::Unknown
        );
        assert_eq!(de::<ClientKind>(codec, "toaster"), ClientKind::Other);
        assert_eq!(de::<RemoteKind>(codec, "watch"), RemoteKind::Unknown);
        assert_eq!(
            de::<RemoteErrorReason>(codec, "quota"),
            RemoteErrorReason::Unknown
        );
        assert_eq!(
            de::<CallerKind>(codec, "future_caller"),
            CallerKind::Unknown
        );
    }
    assert_eq!(
        serde_json::from_str::<RemoteState>(r#"{"kind":"paused"}"#).unwrap(),
        RemoteState::Unknown
    );
    assert_eq!(
        serde_json::from_str::<Catalog>(r#"{"kind":"future_catalog"}"#).unwrap(),
        Catalog::Unknown
    );
    assert_eq!(
        serde_json::from_str::<ClientKind>(r#""future_client""#).unwrap(),
        ClientKind::Other
    );
    assert!(!ErrorCode::Unknown.is_transient());
}

#[test]
fn unknown_leaf_values_inside_larger_messages_still_decode() {
    let err = br#"{"type":"response","data":{"id":3,"result":{"err":{"code":"quota_wizard","message":"nope"}}}}"#;
    let frame = Frame::new(Codec::Json, bytes::Bytes::from_static(err));
    let msg: ServerMessage = frame.decode_message().unwrap();
    let ServerMessage::Response(r) = msg else {
        panic!("not a response")
    };
    assert_eq!(r.result.unwrap_err().code, ErrorCode::Unknown);

    let snap = br#"{"type":"event","data":{"sub":1,"cursor":{"epoch":1,"seq":1},"body":{"type":"snapshot_required","data":{"reason":"solar_flare"}}}}"#;
    let frame = Frame::new(Codec::Json, bytes::Bytes::from_static(snap));
    let ServerMessage::Event(e) = frame.decode_message().unwrap() else {
        panic!("not an event")
    };
    assert_eq!(
        e.body,
        EventBody::SnapshotRequired {
            reason: SnapshotReason::Unknown
        }
    );

    // New creation metadata values remain readable by older clients.
    let mut attributed = serde_json::to_value(EventBody::WorktreeUpserted(worktree())).unwrap();
    attributed["data"]["created_by"] = serde_json::json!({
        "via": "future_client",
        "kind": "fork_from_branch",
        "client": "future fleet 9.9.9"
    });
    let expected = Some(fleet_core::model::WorktreeCreation {
        via: fleet_core::model::CreatedVia::Unknown,
        kind: fleet_core::model::CreationKind::Unknown,
        client: Some("future fleet 9.9.9".into()),
        session: None,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    });
    // The GUI speaks MessagePack (named maps): unknown unit variants decode
    // there too.
    let packed = rmp_serde::to_vec_named(&attributed).unwrap();
    let EventBody::WorktreeUpserted(worktree) = rmp_serde::from_slice(&packed).unwrap() else {
        panic!("not a worktree upsert")
    };
    assert_eq!(worktree.created_by, expected);
    let EventBody::WorktreeUpserted(worktree) = serde_json::from_value(attributed).unwrap() else {
        panic!("not a worktree upsert")
    };
    assert_eq!(worktree.created_by, expected);
}

#[tokio::test]
async fn garbage_payload_in_a_well_formed_frame_does_not_end_the_stream() {
    use futures::StreamExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio_util::codec::FramedRead;

    let (mut tx, rx) = tokio::io::duplex(64);
    let mut server = FramedRead::new(rx, ServerCodec::new(Codec::Json));

    let writer = tokio::spawn(async move {
        let mut wire = BytesMut::new();
        wire.extend_from_slice(&frame_of(Codec::Json, b"\x00 total garbage"));
        wire.extend_from_slice(&frame_of(
            Codec::MessagePack,
            &rmp_serde::to_vec_named(&serde_json::json!({
                "type": "request",
                "data": {"id": 2, "body": {"method": "from_the_future"}}
            }))
            .unwrap(),
        ));
        let mut client = ClientCodec::new(Codec::Json);
        client
            .encode(
                ClientMessage::Request(Request::new(3, RequestBody::Ping)),
                &mut wire,
            )
            .unwrap();
        tx.write_all(&wire).await.unwrap();
        tx.shutdown().await.unwrap();
    });

    let first = server.next().await.unwrap().unwrap();
    assert_eq!(first.unwrap_err().salvage, Salvage::Nothing);
    let second = server.next().await.unwrap().unwrap().unwrap_err();
    assert_eq!(
        second.error_response().unwrap().result.unwrap_err().code,
        ErrorCode::Unsupported
    );
    let third = server.next().await.unwrap().unwrap().unwrap();
    assert_eq!(
        third,
        ClientMessage::Request(Request::new(3, RequestBody::Ping))
    );
    assert!(server.next().await.is_none());
    writer.await.unwrap();
}

#[test]
fn framing_errors_stay_fatal() {
    let mut codec = ServerCodec::new(Codec::Json);
    let mut bad_tag = BytesMut::from(&[0u8, 0, 0, 3, 9, b'{', b'}'][..]);
    assert!(matches!(
        codec.decode(&mut bad_tag),
        Err(CodecError::Frame(FrameError::UnknownCodec(9)))
    ));
    let mut oversized = BytesMut::from(&u32::MAX.to_be_bytes()[..]);
    assert!(matches!(
        codec.decode(&mut oversized),
        Err(CodecError::Frame(FrameError::TooLarge { .. }))
    ));
}

// ---- deltas, meta, manifest -------------------------------------------------

#[test]
fn deltas_are_a_separate_server_message_with_a_cursor_for_the_batch() {
    let batch = delta_batch();
    round_trip(&ServerMessage::Deltas(batch.clone()));
    let v = serde_json::to_value(ServerMessage::Deltas(batch)).unwrap();
    assert_eq!(v["type"], "deltas");
    assert_eq!(v["data"]["after"]["seq"], 77);
    assert_eq!(v["data"]["items"].as_array().unwrap().len(), 2);
}

#[test]
fn command_sets_reach_only_explicit_opt_in_subscriptions() {
    let set = EventBody::SessionCommands(session_commands());
    let mut f = SubscriptionFilter::default();
    assert!(!f.matches(&set), "opt-in");
    f.include_commands = true;
    assert!(!f.matches(&set), "never by an empty (= everything) filter");
    f.projects = vec![project_id()];
    assert!(!f.matches(&set), "never by project scope");
    f.sessions = vec![session_id()];
    assert!(f.matches(&set));
    f.include_commands = false;
    assert!(!f.matches(&set));
    f.include_commands = true;
    f.topics.sessions = false;
    assert!(!f.matches(&set));
    // Another session's set is not delivered.
    let mut other = session_commands();
    other.session = fleet_core::SessionId::new();
    f.topics.sessions = true;
    assert!(!f.matches(&EventBody::SessionCommands(other)));
}

#[test]
fn catalog_changes_reach_only_subscriptions_that_ask() {
    let plugins = EventBody::CatalogChanged(Catalog::Plugins);
    let mine = EventBody::CatalogChanged(Catalog::ProjectPlugins {
        project: project_id(),
    });
    let theirs = EventBody::CatalogChanged(Catalog::ProjectPlugins {
        project: fleet_core::ProjectId::new(),
    });
    let mut f = SubscriptionFilter::default();
    for ev in [&plugins, &mine, &theirs] {
        assert!(!f.matches(ev), "opt-in: {ev:?}");
    }
    f.include_catalogs = true;
    for ev in [&plugins, &mine, &theirs] {
        assert!(f.matches(ev), "everything: {ev:?}");
    }
    // A project scope narrows the per-project catalogs only.
    f.projects = vec![project_id()];
    assert!(f.matches(&plugins));
    assert!(f.matches(&mine));
    assert!(!f.matches(&theirs));
    // Topics do not apply: the opt-in is the switch.
    f.topics = Topics::NONE;
    assert!(f.matches(&plugins) && f.matches(&mine));
}

#[test]
fn a_filter_without_the_catalog_opt_in_encodes_as_before() {
    // An older client's filter has no `include_catalogs`: it reads as "no".
    let old: SubscriptionFilter = serde_json::from_str(r#"{"include_deltas":true}"#).unwrap();
    assert!(!old.include_catalogs);
    // A filter that does not ask leaves the field off (an older daemon, and
    // the snapshots, see the same bytes as before); one that asks sends it.
    let plain = serde_json::to_value(SubscriptionFilter::default()).unwrap();
    assert!(plain.get("include_catalogs").is_none(), "{plain}");
    let asking = SubscriptionFilter {
        include_catalogs: true,
        ..SubscriptionFilter::default()
    };
    assert_eq!(
        serde_json::to_value(&asking).unwrap()["include_catalogs"],
        true
    );
    round_trip(&asking);
    // The golden form of a subscription that asks (the `requests` snapshot
    // keeps one that does not, byte for byte as before the field).
    let subscribe = ClientMessage::Request(Request::new(
        3,
        RequestBody::Subscribe {
            filter: SubscriptionFilter {
                projects: vec![project_id()],
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            after: None,
        },
    ));
    insta::assert_snapshot!("subscribe_catalogs", json(&subscribe));
}

#[test]
fn catalog_kinds_are_tagged_and_a_newer_kind_reads_as_unknown() {
    let json_of = |c: Catalog| serde_json::to_string(&EventBody::CatalogChanged(c)).unwrap();
    assert_eq!(
        json_of(Catalog::Plugins),
        r#"{"type":"catalog_changed","data":{"kind":"plugins"}}"#
    );
    assert_eq!(
        json_of(Catalog::ClaudeSettingSources),
        r#"{"type":"catalog_changed","data":{"kind":"claude_setting_sources"}}"#
    );
    assert_eq!(
        json_of(Catalog::McpServers),
        r#"{"type":"catalog_changed","data":{"kind":"mcp_servers"}}"#
    );
    assert_eq!(
        json_of(Catalog::Canopy),
        r#"{"type":"catalog_changed","data":{"kind":"canopy"}}"#
    );
    assert_eq!(
        json_of(Catalog::ProjectPlugins {
            project: project_id()
        }),
        format!(
            r#"{{"type":"catalog_changed","data":{{"kind":"project_plugins","project":"{}"}}}}"#,
            project_id()
        )
    );
    for catalog in [
        Catalog::Plugins,
        Catalog::Endpoints,
        Catalog::ClaudeSettingSources,
        Catalog::Harnesses,
        Catalog::ProjectPlugins {
            project: project_id(),
        },
        Catalog::McpServers,
        Catalog::Canopy,
    ] {
        round_trip(&EventBody::CatalogChanged(catalog));
        let v = serde_json::to_value(catalog).unwrap();
        assert_eq!(v["kind"], catalog.kind());
    }
    // A kind from a newer daemon decodes in both codecs, as `Unknown`.
    let newer = serde_json::json!({
        "type": "catalog_changed",
        "data": {"kind": "future_catalog", "x": 1}
    });
    let parsed: EventBody = serde_json::from_value(newer.clone()).unwrap();
    assert_eq!(parsed, EventBody::CatalogChanged(Catalog::Unknown));
    let packed = rmp_serde::to_vec_named(&newer).unwrap();
    let parsed: EventBody = rmp_serde::from_slice(&packed).unwrap();
    assert_eq!(parsed, EventBody::CatalogChanged(Catalog::Unknown));
}

/// What a client from before `catalog_changed` does with one: its decoder
/// has no such variant, so the frame is a payload failure that names the
/// subscription (the client resnapshots it, and drops the connection after
/// 32 in a row). This is why the daemon sends the variant only to a
/// subscription that opted in.
#[test]
fn an_event_type_a_client_does_not_know_costs_it_a_resnapshot() {
    let mut wire = BytesMut::new();
    let unknown = serde_json::json!({
        "type": "event",
        "data": {
            "sub": 7,
            "cursor": {"epoch": 3, "seq": 9},
            "body": {"type": "some_newer_event", "data": {"kind": "plugins"}}
        }
    });
    for codec in CODECS {
        let payload = match codec {
            Codec::Json => serde_json::to_vec(&unknown).unwrap(),
            Codec::MessagePack => rmp_serde::to_vec_named(&unknown).unwrap(),
        };
        wire.extend_from_slice(&frame_of(codec, &payload));
        let mut client = ClientCodec::new(codec);
        let failure = client.decode(&mut wire).unwrap().unwrap().unwrap_err();
        assert_eq!(
            failure.salvage,
            Salvage::Subscription {
                sub: SubscriptionId(7)
            },
            "{codec:?}"
        );
    }
}

#[test]
fn old_peers_decode_without_the_command_fields() {
    // `open_session` without `include_commands`, a filter without it, and a
    // `session_opened` answer without `commands` (an older peer) all decode.
    let open: RequestBody = serde_json::from_str(&format!(
        r#"{{"method":"open_session","params":{{"session":"{}","tail":10}}}}"#,
        session_id()
    ))
    .unwrap();
    assert!(matches!(
        open,
        RequestBody::OpenSession {
            include_commands: false,
            ..
        }
    ));
    let filter: SubscriptionFilter = serde_json::from_str(r#"{"include_deltas":true}"#).unwrap();
    assert!(!filter.include_commands);
    let ResponseBody::SessionOpened(opened) = all_responses()
        .into_iter()
        .find(|r| matches!(r, ResponseBody::SessionOpened(_)))
        .unwrap()
    else {
        unreachable!()
    };
    let mut value = serde_json::to_value(&opened).unwrap();
    value.as_object_mut().unwrap().remove("commands");
    let parsed: SessionOpened = serde_json::from_value(value).unwrap();
    assert!(parsed.commands.is_none());
}

#[test]
fn delta_filter_matches_scope_and_opt_in() {
    let mut f = SubscriptionFilter::default();
    assert!(!f.matches_delta(session_id(), None), "deltas are opt-in");
    f.include_deltas = true;
    assert!(f.matches_delta(session_id(), None));
    f.projects = vec![project_id()];
    assert!(!f.matches_delta(session_id(), None));
    assert!(f.matches_delta(session_id(), Some(project_id())));
    f.topics.sessions = false;
    assert!(!f.matches_delta(session_id(), Some(project_id())));
}

#[test]
fn empty_meta_is_omitted_and_old_requests_still_parse() {
    let plain = ClientMessage::Request(Request::new(1, RequestBody::Ping));
    assert_eq!(
        json(&plain),
        r#"{"type":"request","data":{"id":1,"body":{"method":"ping"}}}"#
    );
    let back: ClientMessage = serde_json::from_str(&json(&plain)).unwrap();
    assert_eq!(back, plain);
}

#[test]
fn meta_round_trips_and_validates() {
    let next_turn = RequestMeta {
        next_turn: true,
        ..RequestMeta::default()
    };
    assert!(!next_turn.is_empty());
    assert_eq!(json(&next_turn), r#"{"next_turn":true}"#);
    round_trip(&next_turn);
    assert!(
        RequestMeta {
            next_turn: true,
            ..RequestMeta::idempotent("key")
        }
        .validate()
        .is_err()
    );
    assert!(
        RequestMeta {
            next_turn: true,
            deadline_ms: Some(1000),
            ..RequestMeta::default()
        }
        .validate()
        .is_err()
    );
    let mut req = Request::new(4, RequestBody::Ping).with_meta(RequestMeta::idempotent("abc"));
    round_trip(&req);
    assert_eq!(json(&req.meta), r#"{"idempotency_key":"abc"}"#);
    req.meta.include_initial_turn = true;
    assert_eq!(
        json(&req.meta),
        r#"{"idempotency_key":"abc","include_initial_turn":true}"#
    );
    round_trip(&req);
    assert!(req.meta.validate().is_ok());
    req.meta = RequestMeta {
        include_removal_warning: true,
        ..RequestMeta::default()
    };
    round_trip(&req);
    round_trip(&ResponseBody::RemovalWarning("check Git".into()));
    assert!(RequestMeta::default().validate().is_ok());
    for bad in [
        RequestMeta::idempotent(""),
        RequestMeta::idempotent("k".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1)),
        RequestMeta {
            trace_id: Some("t".repeat(MAX_TRACE_ID_LEN + 1).into()),
            ..RequestMeta::default()
        },
    ] {
        let err = bad.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
    }
}

#[test]
fn methods_list_matches_every_request_variant() {
    let requests = all_requests();
    // `all_requests` has one of every variant (the match in `method()` is
    // exhaustive, so a new variant fails to compile there; this keeps the
    // const list and the fixture in step with it).
    let from_variants: Vec<_> = requests.iter().map(RequestBody::method).collect();
    assert_eq!(from_variants, RequestBody::METHODS);
    for body in &requests {
        assert!(RequestBody::is_known_method(body.method()));
    }
    assert!(!RequestBody::is_known_method("teleport_session"));
}

#[test]
fn event_types_list_matches_every_event_variant() {
    let from_variants: Vec<_> = all_events().iter().map(EventBody::type_name).collect();
    // `all_events` has two `session` entries; the tag list names it once.
    let mut dedup = from_variants.clone();
    dedup.dedup();
    assert_eq!(dedup, EventBody::TYPES);
    for body in all_events() {
        let v = serde_json::to_value(&body).unwrap();
        assert_eq!(v["type"], body.type_name());
    }
}

#[test]
fn queued_turn_reply_has_its_own_wire_shape() {
    let turn = turn_id();
    let wire = serde_json::json!({
        "type": "turn_queued",
        "data": { "turn": turn, "queue_position": 2 }
    });
    let queued: ResponseBody = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&queued).unwrap(), wire);
    round_trip(&queued);

    assert_eq!(
        serde_json::to_value(ResponseBody::TurnStarted { turn }).unwrap(),
        serde_json::json!({ "type": "turn_started", "data": { "turn": turn } })
    );
}

#[test]
fn welcome_carries_a_manifest_and_old_welcomes_still_parse() {
    let manifest = Manifest::current();
    assert!(manifest.serves_method("create_session"));
    assert!(!manifest.serves_method("teleport_session"));
    assert!(!manifest.has_feature("anything"));
    assert!(manifest.has_feature("worktree.created_by"));
    assert!(handshake::feature::serves("worktree.created_by"));
    assert!(manifest.has_feature(handshake::feature::SESSION_CREDENTIALS));
    assert!(handshake::feature::serves("session.credentials"));
    assert_eq!(manifest.methods.len(), RequestBody::METHODS.len());
    assert_eq!(manifest.events.len(), EventBody::TYPES.len());

    let welcome = Welcome {
        protocol: PROTOCOL_VERSION,
        epoch: Epoch(3),
        daemon: daemon_info(),
        manifest,
    };
    round_trip(&welcome);

    let mut old = serde_json::to_value(&welcome).unwrap();
    old.as_object_mut().unwrap().remove("manifest");
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &old).unwrap();
        let parsed: Welcome = frame.decode_message().unwrap();
        assert_eq!(parsed.manifest, Manifest::default());
        assert!(!parsed.manifest.serves_method("run_extension"));
    }
}

#[test]
fn scope_filters_and_cursors_default_when_absent() {
    // A pre-4.7 client sends none of the new fields.
    let stop: RequestBody = serde_json::from_str(
        r#"{"method":"stop_session","params":{"id":"ses_0000000000000000000000030c"}}"#,
    )
    .unwrap();
    assert_eq!(
        stop,
        RequestBody::StopSession {
            id: session_id(),
            scope: StopScope::Session
        }
    );
    let interrupt: RequestBody = serde_json::from_str(
        r#"{"method":"interrupt","params":{"session":"ses_0000000000000000000000030c"}}"#,
    )
    .unwrap();
    assert!(matches!(
        interrupt,
        RequestBody::Interrupt {
            scope: StopScope::Session,
            ..
        }
    ));
    let transcript: RequestBody = serde_json::from_str(
        r#"{"method":"get_transcript","params":{"session":"ses_0000000000000000000000030c"}}"#,
    )
    .unwrap();
    assert!(matches!(
        transcript,
        RequestBody::GetTranscript { before: None, .. }
    ));
    let filter: SessionFilter = serde_json::from_str("{}").unwrap();
    assert!(!filter.top_level && !filter.include_hidden);
    // Defaults stay off the wire, so old daemons keep parsing new clients.
    assert_eq!(serde_json::to_string(&filter).unwrap(), "{}");
    let stop = RequestBody::StopSession {
        id: session_id(),
        scope: StopScope::Session,
    };
    assert!(!serde_json::to_string(&stop).unwrap().contains("scope"));
}

#[test]
fn old_session_rows_decode_with_tab_defaults() {
    let mut value = serde_json::to_value(session()).unwrap();
    let object = value.as_object_mut().unwrap();
    object.remove("tab_order");
    object.remove("hidden");
    let old: fleet_core::model::Session = serde_json::from_value(value).unwrap();
    assert_eq!(old.tab_order, 0);
    assert!(!old.hidden);
    assert!(old.select.is_none());
}

#[test]
fn session_opened_round_trips_and_event_seq_is_optional() {
    let ResponseBody::SessionOpened(opened) = all_responses()
        .into_iter()
        .find(|r| matches!(r, ResponseBody::SessionOpened(_)))
        .unwrap()
    else {
        unreachable!()
    };
    let mut value = serde_json::to_value(&opened).unwrap();
    value.as_object_mut().unwrap().remove("event_seq");
    let parsed: SessionOpened = serde_json::from_value(value).unwrap();
    assert_eq!(parsed.event_seq, 0);
}

#[test]
fn a_welcome_and_harness_list_from_before_the_build_id_still_decode() {
    // Additive fields: an older daemon sends neither `build` nor `effort_levels`.
    let old = r#"{"type":"welcome","data":{"protocol":1,"epoch":3,"daemon":{"pid":4242,"version":"0.1.0","started_at":1700000000000},"manifest":{"methods":[],"events":[],"features":[]}}}"#;
    let ServerMessage::Welcome(welcome) = serde_json::from_str(old).unwrap() else {
        panic!("not a welcome");
    };
    assert_eq!(welcome.daemon.build, None);

    let old = r#"{"kind":"claude","capabilities":{"model_select":true,"reasoning_effort":true},"models":[{"id":"opus","name":"Opus"}]}"#;
    let info: HarnessInfo = serde_json::from_str(old).unwrap();
    assert!(info.effort_levels.is_empty() && info.agents.is_empty());
    assert_eq!(info.capabilities.account_plan, None, "additive: no plan");
}

#[test]
fn turn_attachments_are_additive() {
    use fleet_core::attachment::AttachmentRequest;
    use fleet_core::event::ContentBlock;

    // A message without attachments encodes exactly as before the field.
    let plain = serde_json::to_value(TurnInput::text("hi")).unwrap();
    assert_eq!(
        plain,
        serde_json::json!({"content": [{"type": "text", "text": "hi"}]})
    );
    // A request names files by path; the daemon resolves them.
    let send = RequestBody::SendTurn {
        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
        options: fleet_protocol::request::SendOptions::default(),
        session: session_id(),
        input: TurnInput::text("what is this?")
            .with_attachments([AttachmentRequest::new("/home/me/shot.png")]),
        source_label: None,
    };
    round_trip(&ClientMessage::Request(Request::new(1, send.clone())));
    // An older request without the field decodes with none.
    let old: TurnInput = serde_json::from_str(r#"{"content":[]}"#).unwrap();
    assert_eq!(old.attachments, []);

    // The transcript's user item carries the attached block: a `resource`
    // whose `attachment` older clients ignore (they show the URI).
    let attached = ContentBlock::attached("/home/me/.fleet/attachments/s/shot.png", attachment());
    let v = serde_json::to_value(&attached).unwrap();
    assert_eq!(v["type"], "resource");
    assert_eq!(v["attachment"]["kind"], "image");
    let reference = serde_json::to_value(ContentBlock::resource("file:///a.rs")).unwrap();
    assert_eq!(
        reference,
        serde_json::json!({"type": "resource", "uri": "file:///a.rs"})
    );
    let item = Item {
        id: fleet_core::ItemId::new(),
        turn: None,
        body: ItemBody::Message {
            role: Role::User,
            content: vec![
                ContentBlock::Text {
                    text: "what is this?".into(),
                },
                attached,
            ],
        },
        native_id: None,
        parent: None,
        order: Some(7),
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    round_trip(&EventBody::Session {
        project: None,
        event: session_event(EventKind::ItemUpserted { item: item.clone() }),
    });
    insta::assert_snapshot!(
        "turn_attachments",
        [
            json(&ClientMessage::Request(Request::new(1, send))),
            json(&item.body),
        ]
        .join("\n")
    );
}

/// Focus Mode and message sources are additive on the wire: every new
/// field is absent when unset, so an older peer reads the same bytes as
/// before, and a frame from an older peer decodes with the field unset.
#[test]
fn focus_mode_and_message_sources_are_additive() {
    use fleet_core::source::{MessageSource, SentSource};
    // A user item carries its source; a kind from a newer daemon decodes
    // as `unknown` instead of failing the frame.
    let mut item = Item {
        id: fleet_core::ItemId::new(),
        turn: None,
        body: ItemBody::Message {
            role: Role::User,
            content: vec![fleet_core::event::ContentBlock::Text {
                text: "status?".into(),
            }],
        },
        native_id: None,
        parent: None,
        order: Some(3),
        created_at: None,
        source: Some(SentSource {
            source: MessageSource::Cli {
                session: Some(session_id()),
            },
            label: Some("fleet board".into()),
        }),
        hosted_message_id: None,
    };
    round_trip(&EventBody::Session {
        project: None,
        event: session_event(EventKind::ItemUpserted { item: item.clone() }),
    });
    let mut wire = serde_json::to_value(&item).unwrap();
    assert_eq!(wire["source"]["via"], "cli");
    wire["source"]["via"] = "pager".into();
    let newer: Item = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(newer.source.unwrap().source, MessageSource::Unknown);
    wire.as_object_mut().unwrap().remove("source");
    let older: Item = serde_json::from_value(wire).unwrap();
    assert_eq!(older.source, None);
    item.source = None;
    assert!(serde_json::to_value(&item).unwrap().get("source").is_none());

    // A focused response reaches an older client as an assistant message
    // with the same text; every other item passes through.
    let focused = Item {
        body: ItemBody::FocusedResponse {
            text: "Tests pass. **Merge?**".into(),
        },
        ..item.clone()
    };
    round_trip(&focused);
    assert_eq!(
        serde_json::to_value(&focused.body).unwrap(),
        serde_json::json!({"type": "focused_response", "text": "Tests pass. **Merge?**"})
    );
    let down = focused.downgraded_focused().unwrap();
    assert_eq!(
        down.body,
        ItemBody::Message {
            role: Role::Assistant,
            content: vec![fleet_core::event::ContentBlock::Text {
                text: "**Focused Response**\n\nTests pass. **Merge?**".into()
            }],
        }
    );
    assert_eq!((down.id, down.order), (focused.id, focused.order));
    assert!(item.downgraded_focused().is_none());

    // Requests: an unset label or focus is not sent, and a request from an
    // older client decodes with none.
    let send = RequestBody::SendTurn {
        session: session_id(),
        input: TurnInput::text("hi"),
        options: fleet_protocol::request::SendOptions::default(),
        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
        source_label: None,
    };
    let steer = RequestBody::Steer {
        session: session_id(),
        input: TurnInput::text("hi"),
        source_label: None,
    };
    let update = RequestBody::UpdateSession {
        pinned: None,
        id: session_id(),
        title: None,
        hidden: None,
        tab_order: None,
        focus: None,
    };
    for request in [send, steer, update] {
        let wire = serde_json::to_value(&request).unwrap();
        let data = &wire["params"];
        assert!(
            data.get("source_label").is_none() && data.get("focus").is_none(),
            "{wire}"
        );
        assert_eq!(
            serde_json::from_value::<RequestBody>(wire).unwrap(),
            request
        );
    }

    // The session row: Focus Mode off is not written; on round-trips.
    let mut row = session();
    assert!(serde_json::to_value(&row).unwrap().get("focus").is_none());
    row.focus = true;
    assert_eq!(serde_json::to_value(&row).unwrap()["focus"], true);
    round_trip(&row);
}

#[test]
fn background_work_is_additive_on_the_session_row() {
    // The field is only there while there is work: a session without any
    // encodes exactly as it did before the field existed.
    let plain = serde_json::to_value(session()).unwrap();
    assert!(plain.get("background").is_none(), "{plain}");
    let busy = session_with_background();
    let v = serde_json::to_value(&busy).unwrap();
    assert_eq!(v["background"].as_array().unwrap().len(), 2);
    assert_eq!(v["background"][0]["kind"], "shell");
    assert_eq!(v["background"][1]["agent_type"], "reviewer");
    assert!(v["background"][0].get("parent").is_none());
    round_trip(&EventBody::SessionUpserted(busy.clone()));
    // The golden form of the upsert a client sees while work runs.
    insta::assert_snapshot!(
        "session_background",
        json(&ServerMessage::Event(EventEnvelope {
            sub: SubscriptionId(5),
            cursor: Cursor {
                epoch: Epoch(3),
                seq: 12,
            },
            body: EventBody::SessionUpserted(busy),
        }))
    );

    // A row from a daemon that predates the field decodes with none; one
    // with a task kind newer than this build reads it as `other`.
    let back: fleet_core::model::Session = serde_json::from_value(plain).unwrap();
    assert_eq!(back.background, Vec::new());
    let mut newer = v;
    newer["background"][0]["kind"] = "hologram".into();
    let back: fleet_core::model::Session = serde_json::from_value(newer).unwrap();
    assert_eq!(
        back.background[0].kind,
        fleet_core::background::BackgroundKind::Other
    );
}

#[test]
fn a_waiting_delegation_names_the_limit_it_waits_on() {
    use fleet_core::model::{DelegationPhase, DelegationStatus, DelegationWait};
    // Not waiting: the record encodes exactly as before the field existed.
    let plain = serde_json::to_value(delegation()).unwrap();
    assert!(plain.get("waiting_on").is_none(), "{plain}");
    let mut queued = delegation();
    queued.status = DelegationStatus::Queued;
    queued.phase = DelegationPhase::Queued;
    queued.results.clear();
    queued.waiting_on = Some(DelegationWait::LiveSessions);
    round_trip(&EventBody::DelegationUpserted(queued.clone()));
    // The golden form of the upsert a client sees while it waits.
    insta::assert_snapshot!(
        "delegation_waiting_on",
        json(&ServerMessage::Event(EventEnvelope {
            sub: SubscriptionId(5),
            cursor: Cursor {
                epoch: Epoch(3),
                seq: 13,
            },
            body: EventBody::DelegationUpserted(queued.clone()),
        }))
    );
    let mut tree = queued;
    tree.waiting_on = Some(DelegationWait::TreeConcurrency);
    assert!(json(&tree).contains(r#""waiting_on":"tree_concurrency""#));

    // The mark of a delegate with no sign of work: absent when it is off.
    assert!(plain.get("silent").is_none(), "{plain}");
    let mut silent = delegation();
    silent.silent = true;
    assert_eq!(serde_json::to_value(&silent).unwrap()["silent"], true);
    round_trip(&EventBody::DelegationUpserted(silent));

    // A record from a daemon that predates the field decodes with none; a
    // limit newer than this build reads as `other`.
    let back: fleet_core::model::Delegation = serde_json::from_value(plain).unwrap();
    assert_eq!(back.waiting_on, None);
    assert!(!back.silent);
    let mut newer = serde_json::to_value(&tree).unwrap();
    newer["waiting_on"] = "gpu_hours".into();
    let back: fleet_core::model::Delegation = serde_json::from_value(newer).unwrap();
    assert_eq!(back.waiting_on, Some(DelegationWait::Other));
    assert!(Manifest::current().has_feature(handshake::feature::DELEGATION_WAITING_ON));
    assert!(handshake::feature::serves("delegation.waiting_on"));
}

#[test]
fn the_manifest_announces_background_work() {
    let manifest = Manifest::current();
    assert!(manifest.has_feature(handshake::feature::SESSION_BACKGROUND));
    assert!(handshake::feature::serves("session.background"));
}

#[test]
fn session_endpoint_requires_an_explicit_choice_and_announces_support() {
    assert!(Manifest::current().has_feature(handshake::feature::SESSION_ENDPOINT));
    assert!(handshake::feature::serves("session.endpoint"));
    for endpoint in [None, Some(common::endpoint_profile().id)] {
        let request = RequestBody::UpdateSessionEndpoint {
            id: session_id(),
            endpoint,
        };
        round_trip(&request);
        let wire = serde_json::to_value(&request).unwrap();
        assert!(wire["params"].as_object().unwrap().contains_key("endpoint"));
    }
    let missing = serde_json::json!({ "method": "update_session_endpoint", "params": { "id": session_id() } });
    assert!(serde_json::from_value::<RequestBody>(missing).is_err());
}

#[test]
fn endpoint_details_are_optional_additions_and_announced() {
    assert!(Manifest::current().has_feature(handshake::feature::ENDPOINT_DETAILS));
    // A daemon from before the fields sends neither, and reads as "unknown".
    let old = serde_json::json!({
        "profile": serde_json::to_value(common::endpoint_profile()).unwrap(),
        "source": "config"
    });
    let info: EndpointInfo = serde_json::from_value(old).unwrap();
    assert!(info.default_for.is_empty() && info.connection.is_none());
    let old = serde_json::json!({
        "endpoint": fleet_core::EndpointId::from_uuid(uuid::Uuid::from_u128(1)),
        "name": "cpa", "via": "gateway", "path": "/v1/models",
        "ok": false, "elapsed_ms": 4
    });
    let test: EndpointTest = serde_json::from_value(old).unwrap();
    assert_eq!(
        (
            test.failure,
            test.models.len(),
            test.models_total,
            test.proxy_version
        ),
        (None, 0, 0, None)
    );
    // A failure reason a newer daemon invents reads as `other`.
    let newer = serde_json::json!("hologram");
    assert_eq!(
        serde_json::from_value::<TestFailure>(newer).unwrap(),
        TestFailure::Other
    );
}

// ---- structured questions --------------------------------------------------

fn sample_questions() -> Vec<fleet_core::question::Question> {
    use fleet_core::question::{Question, QuestionInput, QuestionOption};
    vec![
        Question {
            id: "Which planet is closest to the Sun?".into(),
            header: "Planet".into(),
            prompt: "Which planet is closest to the Sun?".into(),
            input: QuestionInput::Choice {
                options: vec![
                    QuestionOption {
                        label: "Venus".into(),
                        description: Some("Second".into()),
                        preview: None,
                    },
                    QuestionOption {
                        label: "Mercury".into(),
                        description: Some("First".into()),
                        preview: Some("☿".into()),
                    },
                ],
                multi_select: false,
                other: true,
            },
            required: false,
            secret: false,
            placeholder: None,
        },
        Question {
            id: "token".into(),
            header: "".into(),
            prompt: "Paste the deploy token".into(),
            input: QuestionInput::Text { multiline: false },
            required: true,
            secret: true,
            placeholder: Some("ghp_…".into()),
        },
    ]
}

fn questions_request(
    delivery: fleet_core::question::QuestionDelivery,
    questions: Vec<fleet_core::question::Question>,
) -> fleet_core::event::ApprovalRequest {
    fleet_core::event::ApprovalRequest {
        id: request_id(),
        turn: turn_id(),
        item: None,
        subject: fleet_core::event::ApprovalSubject::Questions {
            delivery,
            questions,
        },
        options: Vec::new(),
    }
}

#[test]
fn structured_questions_are_new_shapes_with_a_downgrade_for_older_clients() {
    use fleet_core::event::{ApprovalSubject, Decision};
    use fleet_core::question::{Answer, QuestionDelivery, Reply, Unanswered};

    let request = questions_request(QuestionDelivery::Blocking, sample_questions());
    let asked = EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ApprovalRequested {
            request: request.clone(),
        }),
    };
    let answers = Decision::Answers {
        answers: vec![
            Answer {
                question: "Which planet is closest to the Sun?".into(),
                reply: Reply::Given {
                    chosen: vec!["Mercury".into()],
                    text: None,
                    notes: Some("closest".into()),
                },
            },
            Answer {
                question: "token".into(),
                reply: Reply::Unanswered {
                    reason: Unanswered::Skipped,
                },
            },
        ],
    };
    let resolved = EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ApprovalResolved {
            request: request.id,
            decision: answers.clone(),
        }),
    };
    let respond = RequestBody::RespondApproval {
        session: session_id(),
        request: request.id,
        decision: answers,
    };
    let async_asked = EventBody::Session {
        project: None,
        event: session_event(EventKind::ApprovalRequested {
            request: questions_request(QuestionDelivery::Async, sample_questions()[..1].to_vec()),
        }),
    };
    for body in [&asked, &resolved, &async_asked] {
        round_trip(body);
    }
    round_trip(&ClientMessage::Request(Request::new(1, respond.clone())));
    let hello = ClientMessage::Hello(Hello {
        protocol: ProtocolRange { min: 1, max: 1 },
        codec: Codec::MessagePack,
        client: ClientInfo {
            kind: ClientKind::Gui,
            name: "fleet-gui".into(),
            version: "0.1.0".into(),
        },
        features: vec![handshake::feature::APPROVAL_QUESTIONS.into()],
        client_nonce: None,
        session: None,
    });
    round_trip(&hello);
    let ClientMessage::Hello(h) = &hello else {
        unreachable!()
    };
    assert!(h.understands("approval.questions"));
    // An older daemon reads the Hello and ignores the field.
    let older: serde_json::Value = serde_json::to_value(&hello).unwrap();
    assert_eq!(older["data"]["features"][0], "approval.questions");

    // Downgraded: shapes every older client decodes. A lone single-select
    // question offers its choices as options; everything reads as text.
    let down = asked
        .downgraded_for(fleet_core::event::ApprovalShapes::NONE)
        .unwrap();
    let EventBody::Session { event, .. } = &down else {
        unreachable!()
    };
    let EventKind::ApprovalRequested { request: older } = &event.kind else {
        unreachable!()
    };
    let ApprovalSubject::Question { prompt } = &older.subject else {
        panic!("{older:?}")
    };
    assert!(prompt.contains("1. [Planet] Which planet") && prompt.contains("2) Mercury: First"));
    assert!(
        older.options.is_empty(),
        "two questions: answered with text"
    );
    let one = questions_request(QuestionDelivery::Blocking, sample_questions()[..1].to_vec());
    let older_one = one.downgraded().unwrap();
    assert_eq!(older_one.options.len(), 2);
    assert_eq!(older_one.options[1].id, "choice:1");
    let EventBody::Session { event, .. } = resolved
        .downgraded_for(fleet_core::event::ApprovalShapes::NONE)
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(
        event.kind,
        EventKind::ApprovalResolved {
            request: request.id,
            decision: Decision::Answered {
                text: "Which planet is closest to the Sun?: Mercury\ntoken: (skipped)".into()
            }
        }
    );
    // Everything else passes through untouched (and allocates nothing).
    assert!(all_events().iter().all(|e| {
        e.downgraded_for(fleet_core::event::ApprovalShapes::NONE)
            .is_none()
    }));
    let mut snapshot = vec![one.clone()];
    downgrade_approvals(&mut snapshot, fleet_core::event::ApprovalShapes::NONE);
    assert_eq!(snapshot, std::slice::from_ref(&older_one));

    insta::assert_snapshot!(
        "questions",
        [
            json(&hello),
            json(&ServerMessage::Event(EventEnvelope {
                sub: SubscriptionId(5),
                cursor: Cursor {
                    epoch: Epoch(3),
                    seq: 12,
                },
                body: asked,
            })),
            json(&async_asked),
            json(&resolved),
            json(&ClientMessage::Request(Request::new(1, respond))),
            json(&down),
            json(&older_one),
        ]
        .join("\n")
    );
}

#[test]
fn proposed_plans_are_a_new_shape_with_a_downgrade_for_older_clients() {
    use fleet_core::event::{ApprovalRequest, ApprovalShapes, ApprovalSubject, Decision};
    use fleet_core::plan;

    const PLAN: &str = "# Clamp retry backoff\n\n## Phase 1: Clamp\n1. Clamp the exponent.";
    let request = ApprovalRequest {
        id: request_id(),
        turn: turn_id(),
        item: Some(item_id()),
        subject: ApprovalSubject::Plan { plan: PLAN.into() },
        options: plan::options(),
    };
    let asked = EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ApprovalRequested {
            request: request.clone(),
        }),
    };
    let implement = Decision::Selected {
        option: plan::IMPLEMENT.into(),
        effect: fleet_core::event::DecisionEffect::AllowOnce,
        message: None,
    };
    let resolved = EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ApprovalResolved {
            request: request.id,
            decision: implement.clone(),
        }),
    };
    let feedback = RequestBody::RespondApproval {
        session: session_id(),
        request: request.id,
        decision: Decision::Selected {
            option: plan::KEEP_PLANNING.into(),
            effect: fleet_core::event::DecisionEffect::DenyOnce,
            message: Some("cap at 60 s".into()),
        },
    };
    // The plan as a transcript item: its text rides along with the entries.
    let item = EventBody::Session {
        project: Some(project_id()),
        event: session_event(EventKind::ItemUpserted {
            item: Item {
                id: item_id(),
                turn: Some(turn_id()),
                body: ItemBody::Plan {
                    entries: vec![fleet_core::event::PlanEntry {
                        text: "Clamp the exponent.".into(),
                        status: fleet_core::event::PlanStatus::Pending,
                    }],
                    markdown: Some(PLAN.into()),
                    explanation: None,
                },
                native_id: Some("plan-1".into()),
                parent: None,
                order: Some(9),
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        }),
    };
    for body in [&asked, &resolved, &item] {
        round_trip(body);
    }
    round_trip(&ClientMessage::Request(Request::new(1, feedback.clone())));
    let hello = ClientMessage::Hello(Hello {
        protocol: ProtocolRange { min: 1, max: 1 },
        codec: Codec::MessagePack,
        client: ClientInfo {
            kind: ClientKind::Gui,
            name: "fleet-gui".into(),
            version: "0.1.0".into(),
        },
        features: vec![
            handshake::feature::APPROVAL_QUESTIONS.into(),
            handshake::feature::APPROVAL_PLAN.into(),
        ],
        client_nonce: None,
        session: None,
    });
    round_trip(&hello);
    let ClientMessage::Hello(h) = &hello else {
        unreachable!()
    };
    assert_eq!(h.approval_shapes(), ApprovalShapes::ALL);
    assert!(handshake::feature::serves("approval.plan"));

    // A client with questions but not plans gets a question with the same
    // options; the decisions on a plan are shapes it already decodes.
    let questions_only = ApprovalShapes {
        questions: true,
        plans: false,
    };
    let down = asked.downgraded_for(questions_only).unwrap();
    let EventBody::Session { event, .. } = &down else {
        unreachable!()
    };
    let EventKind::ApprovalRequested { request: older } = &event.kind else {
        unreachable!()
    };
    assert_eq!(
        older.subject,
        ApprovalSubject::Question {
            prompt: format!("Implement this plan?\n\n{PLAN}")
        }
    );
    assert_eq!(older.options, request.options);
    assert!(resolved.downgraded_for(ApprovalShapes::NONE).is_none());
    assert!(asked.downgraded_for(ApprovalShapes::ALL).is_none());
    // A plan-aware client without structured questions keeps the plan.
    assert!(
        asked
            .downgraded_for(ApprovalShapes {
                questions: false,
                plans: true
            })
            .is_none()
    );
    let mut snapshot = vec![request.clone()];
    downgrade_approvals(&mut snapshot, ApprovalShapes::ALL);
    assert_eq!(snapshot, std::slice::from_ref(&request));
    downgrade_approvals(&mut snapshot, ApprovalShapes::NONE);
    assert_eq!(snapshot, std::slice::from_ref(older));
    // An older client reads the plan item and ignores its text.
    let older_item: serde_json::Value = serde_json::to_value(&item).unwrap();
    assert_eq!(
        older_item["data"]["event"]["kind"]["item"]["body"]["markdown"],
        PLAN
    );

    insta::assert_snapshot!(
        "plans",
        [
            json(&hello),
            json(&asked),
            json(&resolved),
            json(&ClientMessage::Request(Request::new(1, feedback))),
            json(&item),
            json(&down),
        ]
        .join("\n")
    );
}

#[test]
fn account_proxy_requests_and_results_have_a_stable_wire_shape() {
    use fleet_core::endpoint::SecretRef;

    let lines = [
        json(&RequestBody::GetAccountProxy),
        json(&RequestBody::SetAccountProxy {
            url: "http://127.0.0.1:8317".into(),
            key: Some(SecretRef("env:CPA_KEY".into())),
        }),
        json(&RequestBody::SetAccountProxy {
            url: "https://cpa.example.com".into(),
            key: None,
        }),
        json(&RequestBody::TestAccountProxy),
        json(&RequestBody::RemoveAccountProxy),
        json(&ResponseBody::AccountProxy(None)),
        json(&ResponseBody::AccountProxyResult(account_proxy_result())),
    ];
    insta::assert_snapshot!("account_proxy", lines.join("\n"));
    for body in [
        RequestBody::GetAccountProxy,
        RequestBody::TestAccountProxy,
        RequestBody::RemoveAccountProxy,
    ] {
        round_trip(&body);
    }
    round_trip(&ResponseBody::AccountProxyResult(account_proxy_result()));
    assert!(fleet_protocol::handshake::feature::serves(
        fleet_protocol::handshake::feature::ACCOUNT_PROXY_CONNECTION
    ));
}

#[test]
fn mcp_server_secret_value_serializes_transparently_and_redacts_debug() {
    let raw = "synthetic-secret-value";
    let value = McpSecretValue::from(raw.to_owned());
    assert_eq!(value.expose(), raw);
    assert_eq!(json(&value), json(&raw));
    assert_eq!(format!("{value:?}"), "<redacted>");

    let request = RequestBody::SetMcpServerSecret {
        name: "sample-mcp".parse().unwrap(),
        slot: McpSecretSlotId::Header {
            name: "x-api-key".into(),
        },
        value,
        expected_revision: 4,
    };
    let debug = format!("{request:?}");
    assert!(!debug.contains(raw), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    round_trip(&request);

    let manifest = Manifest::current();
    assert!(manifest.has_feature(handshake::feature::MCP_SERVERS_CATALOG));
    assert!(handshake::feature::serves(
        handshake::feature::MCP_SERVERS_CATALOG
    ));
}

#[test]
fn managed_mcp_secret_slots_round_trip_in_both_codecs() {
    use fleet_core::endpoint::SecretRef;
    use fleet_core::mcp_servers::SecretSlot;

    for slot in [
        SecretSlot::Unset,
        SecretSlot::Ref(SecretRef("env:TEST_KEY".into())),
        SecretSlot::Stored,
    ] {
        round_trip(&slot);
    }
}

#[test]
fn an_unknown_proxy_failure_reads_as_other() {
    let known: ProxyFailure = serde_json::from_str(r#""not_proxy""#).unwrap();
    assert_eq!(known, ProxyFailure::NotProxy);
    let newer: ProxyFailure = serde_json::from_str(r#""quota_exhausted""#).unwrap();
    assert_eq!(newer, ProxyFailure::Other);
    // A check from a newer daemon still decodes whole.
    let check: ProxyCheck = serde_json::from_str(
        r#"{"ok":false,"failure":"quota_exhausted","checked_at":1,"elapsed_ms":2,"extra":true}"#,
    )
    .unwrap();
    assert_eq!(check.failure, Some(ProxyFailure::Other));
    assert_eq!(check.models, Vec::new());
}

#[test]
fn update_project_source_is_additive_and_omitted_for_legacy_calls() {
    let legacy = serde_json::json!({"method":"update_project", "params":{"id":project_id(), "local_repo":"/src/demo"}});
    let decoded: RequestBody = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(
        decoded,
        RequestBody::UpdateProject {
            id: project_id(),
            local_repo: Some("/src/demo".into()),
            source: None,
            allow_unrelated_history: false,
            reuse: None,
        }
    );
    assert_eq!(serde_json::to_value(&decoded).unwrap(), legacy);
    let changed = RequestBody::UpdateProject {
        id: project_id(),
        local_repo: None,
        source: Some("https://example.com/demo.git".into()),
        allow_unrelated_history: false,
        reuse: None,
    };
    round_trip(&changed);
    insta::assert_json_snapshot!("update_project_source", changed);
    assert!(Manifest::current().has_feature(handshake::feature::UPDATE_PROJECT_SOURCE));
    let mut opt_in = serde_json::to_value(&changed).unwrap();
    opt_in["params"]["allow_unrelated_history"] = true.into();
    let decoded: RequestBody = serde_json::from_value(opt_in.clone()).unwrap();
    assert!(matches!(
        decoded,
        RequestBody::UpdateProject {
            allow_unrelated_history: true,
            ..
        }
    ));
    assert_eq!(serde_json::to_value(&decoded).unwrap(), opt_in);
    assert!(
        Manifest::current().has_feature(handshake::feature::UPDATE_PROJECT_ALLOW_UNRELATED_HISTORY)
    );
}

#[test]
fn turn_outcomes_are_additive_and_downgrade_for_old_clients() {
    use fleet_core::event::{Notice, Severity, TurnOutcome};
    use fleet_core::model::LastTurn;

    // The row's field is only there once a turn ended: a session without one
    // encodes exactly as it did before the field existed, and a row from a
    // daemon that predates it decodes with none.
    let plain = serde_json::to_value(session()).unwrap();
    assert!(plain.get("last_turn").is_none(), "{plain}");
    let back: fleet_core::model::Session = serde_json::from_value(plain).unwrap();
    assert_eq!(back.last_turn, None);

    let failed = TurnOutcome::Failed {
        message: "workspace routing discovery unauthorized (401)".into(),
        retryable: false,
    };
    let row = fleet_core::model::Session {
        last_turn: Some(LastTurn::new(turn_id(), T0, &failed)),
        ..session()
    };
    round_trip(&EventBody::SessionUpserted(row.clone()));

    // The two new item kinds, as a client sees them.
    let end = Item {
        id: item_id(),
        turn: Some(turn_id()),
        body: ItemBody::TurnEnd(failed.clone()),
        native_id: None,
        parent: None,
        order: Some(8),
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    let notice = Item {
        body: ItemBody::Notice(Notice {
            severity: Severity::Error,
            code: "rate_limited".into(),
            message: "slow down".into(),
            limit: None,
            compaction: None,
        }),
        ..end.clone()
    };
    let interrupted = Item {
        body: ItemBody::TurnEnd(TurnOutcome::Interrupted),
        ..end.clone()
    };
    for item in [&end, &notice, &interrupted] {
        round_trip(&EventBody::Session {
            project: None,
            event: session_event(EventKind::ItemUpserted { item: item.clone() }),
        });
    }
    insta::assert_snapshot!(
        "turn_outcomes",
        [
            json(&EventBody::SessionUpserted(row)),
            json(&end.body),
            json(&notice.body),
            json(&interrupted.body),
        ]
        .join("\n")
    );

    // The feature is announced, and both ways: a client that did not list it
    // gets a system message with the row's words.
    assert!(Manifest::current().has_feature(handshake::feature::TURN_OUTCOMES));
    let said = |item: &Item| match item.downgraded().unwrap().body {
        ItemBody::Message { role, content } => (role, content),
        other => panic!("not downgraded: {other:?}"),
    };
    let text = |t: &str| vec![fleet_core::event::ContentBlock::Text { text: t.into() }];
    assert_eq!(
        said(&end),
        (
            Role::System,
            text("turn failed: workspace routing discovery unauthorized (401)")
        )
    );
    assert_eq!(said(&interrupted), (Role::System, text("turn interrupted")));
    assert_eq!(
        said(&notice),
        (Role::System, text("error (rate_limited): slow down"))
    );
    // Everything else is left alone (no allocation, no change).
    let message = Item {
        body: ItemBody::Reasoning { text: "hm".into() },
        ..end.clone()
    };
    assert!(message.downgraded().is_none());
    let mut items = vec![message.clone(), end.clone()];
    downgrade_items(&mut items);
    assert_eq!(items[0], message);
    assert!(matches!(items[1].body, ItemBody::Message { .. }));
    assert_eq!(items[1].order, Some(8), "position and turn are kept");
    assert_eq!(items[1].turn, Some(turn_id()));

    // An event: only an item upsert of those kinds changes.
    let event = |item: &Item| EventBody::Session {
        project: None,
        event: session_event(EventKind::ItemUpserted { item: item.clone() }),
    };
    let older = event(&end).downgraded_for_turn_outcomes().unwrap();
    assert!(matches!(
        older,
        EventBody::Session { event: fleet_core::SessionEvent { kind: EventKind::ItemUpserted { item }, seq: 9, .. }, .. }
            if matches!(item.body, ItemBody::Message { role: Role::System, .. })
    ));
    assert!(event(&message).downgraded_for_turn_outcomes().is_none());
    assert!(
        EventBody::SessionUpserted(session())
            .downgraded_for_turn_outcomes()
            .is_none()
    );
}

#[test]
fn consent_reads_accept_future_modes_but_requests_do_not() {
    use fleet_core::plugins::{PluginPatch, PluginSelection};
    use serde_json::{from_value, json};

    let mut entry = plugin_entry();
    let grants = ["tools", "ui.session_panel"];
    entry.inventory.extension =
        Some(from_value(json!({"id":entry.name,"executable":true,"grants":grants})).unwrap());
    let mut row = json!({"id":entry.name,"digest":entry.root,"grants":grants,"mode":"future"});
    let replace = |value: &serde_json::Value| {
        from_value::<RequestBody>(json!({"method":"set_project_plugins","params":{
            "project":project_id(),"selection":{"extensions":[value]}}}))
    };
    assert!(replace(&row).is_err());
    let mut stamped_mode = row.clone();
    stamped_mode["mode"] = json!("stamped_declared");
    assert!(replace(&stamped_mode).is_err());
    for op in ["enable", "set_mode"] {
        let mut change = row.clone();
        change["op"] = json!(op);
        let patch = |value| from_value::<PluginPatch>(json!({"extensions":[value]}));
        assert!(patch(change.clone()).is_err());
        change["mode"] = json!("declared");
        change["restriction"] = json!(true);
        assert!(patch(change).is_err());
    }
    let selection: PluginSelection =
        from_value(json!({"enabled":[entry.name],"extensions":[row]})).unwrap();
    assert_eq!(selection.extensions[0].mode.as_str(), "unknown");
    assert!(selection.active_extension(&entry).is_none());
    assert_eq!(
        serde_json::to_value(&selection).unwrap()["extensions"][0],
        row
    );
    round_trip(&ResponseBody::ProjectPlugins(selection.into()));
    row["mode"] = json!("declared");
    let selection: PluginSelection =
        from_value(json!({"enabled":[entry.name],"extensions":[row]})).unwrap();
    assert!(selection.active_extension(&entry).is_some());
    let stamp = &selection.extensions[0].stamp;
    assert!(stamp.changed_at.is_none() && !stamp.seen);
    for field in ["seen", "changed_by", "changed_at", "session", "origin"] {
        let mut stamped = row.clone();
        stamped[field] = json!(null);
        assert!(replace(&stamped).is_err());
        stamped["op"] = json!("enable");
        assert!(from_value::<PluginPatch>(json!({"extensions":[stamped]})).is_err());
    }
    row["restriction"] = json!({"limit": 1});
    let restricted: PluginSelection =
        from_value(json!({"enabled":[entry.name],"extensions":[row]})).unwrap();
    assert!(restricted.active_extension(&entry).is_none());
    round_trip(&ResponseBody::ProjectPlugins(restricted.into()));
    assert!(replace(&row).is_err());
    round_trip(&RequestBody::SetProjectPlugins {
        project: project_id(),
        selection,
        mcp_servers: None,
    });
}

#[test]
fn consent_wire() {
    use fleet_core::plugins::{PluginPatch, PluginSelection};
    use serde_json::{json, to_value};

    let digest = "1".repeat(64);
    let changes = json!([
        {"op":"enable","id":"notes","digest":digest,"grants":["tools"],"mode":"tools_only"},
        {"op":"set_mode","id":"demo","digest":digest,"grants":[],"mode":"declared"},
        {"op":"disable","id":"todo"}
    ]);
    let patch: PluginPatch = serde_json::from_value(json!({"extensions":changes})).unwrap();
    assert_eq!(to_value(&patch).unwrap()["extensions"], changes);
    round_trip(&RequestBody::UpdateSessionPlugins {
        session: session_id(),
        patch: patch.clone(),
    });
    round_trip(&RequestBody::UpdateProjectPlugins {
        project: project_id(),
        patch,
    });
    let records = json!([{"id":"demo","digest":digest,"grants":[],"mode":"declared"},
        {"id":"notes","digest":digest,"grants":["tools"],"mode":"tools_only","stale":true}]);
    let selection: PluginSelection = serde_json::from_value(json!({"extensions":records})).unwrap();
    assert_eq!(to_value(&selection).unwrap()["extensions"], records);
    let mut info = session_plugins_info();
    info.selection = selection.clone();
    round_trip(&EventBody::SessionPlugins(info.clone()));
    round_trip(&ResponseBody::SessionPlugins(info));
    round_trip(&ResponseBody::ProjectPlugins(selection.into()));
    for old in [
        to_value(plugin_selection()).unwrap(),
        to_value(plugin_patch()).unwrap(),
    ] {
        assert!(old.get("extensions").is_none());
    }
    let old = json!({"id":"notes","executable":true});
    let member: fleet_core::plugins::PluginExtension = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(to_value(member).unwrap(), old);
    let mut entry = plugin_entry();
    entry.inventory.extension = Some(
        serde_json::from_value(json!({
            "id":"notes", "executable":true, "grants":[]
        }))
        .unwrap(),
    );
    assert_eq!(
        to_value(&entry).unwrap()["inventory"]["extension"]["grants"],
        json!([])
    );
    round_trip(&ResponseBody::Plugin(entry));
    assert!(Manifest::current().has_feature("extensions.consent"));
}

#[test]
fn managed_mcp_selection_fields_are_additive() {
    use fleet_core::plugins::{PluginPatch, PluginSelection};
    let old_session = serde_json::json!({"method":"set_session_plugins", "params":{"session":session_id(),"enabled_plugins":[]}});
    let old_project = serde_json::json!({"method":"set_project_plugins", "params":{"project":project_id(),"selection":{"enabled":[],"disabled_skills":[]}}});
    assert!(matches!(
        serde_json::from_value::<RequestBody>(old_session).unwrap(),
        RequestBody::SetSessionPlugins {
            mcp_servers: None,
            ..
        }
    ));
    assert!(matches!(
        serde_json::from_value::<RequestBody>(old_project).unwrap(),
        RequestBody::SetProjectPlugins {
            mcp_servers: None,
            ..
        }
    ));
    let old_create = serde_json::json!({"harness":{"kind":"codex"},"plugins":[]});
    assert!(
        serde_json::from_value::<CreateSession>(old_create)
            .unwrap()
            .mcp_servers
            .is_none()
    );
    let selection = PluginSelection {
        mcp_servers: vec!["docs".into()],
        ..Default::default()
    };
    let messages = [
        RequestBody::SetSessionPlugins {
            session: session_id(),
            enabled_plugins: vec![],
            disabled_skills: vec![],
            mcp_servers: Some(vec!["docs".into()]),
        },
        RequestBody::SetProjectPlugins {
            project: project_id(),
            selection,
            mcp_servers: Some(vec!["docs".into()]),
        },
        RequestBody::UpdateSessionPlugins {
            session: session_id(),
            patch: PluginPatch {
                enable_mcp: vec!["docs".into()],
                disable_mcp: vec!["search".into()],
                ..Default::default()
            },
        },
        RequestBody::CreateSession(
            serde_json::from_value(
                serde_json::json!({"harness":{"kind":"codex"},"mcp_servers":["docs"]}),
            )
            .unwrap(),
        ),
    ];
    for message in &messages {
        round_trip(message);
    }
    insta::assert_snapshot!(
        "managed_mcp_selection",
        messages.iter().map(json).collect::<Vec<_>>().join("\n")
    );
    assert!(Manifest::current().has_feature(handshake::feature::MCP_SERVERS_SELECTION));
}

#[test]
fn managed_mcp_oauth_states_and_outcomes_round_trip_without_credentials() {
    use fleet_core::mcp_servers::{McpAuthState, McpSignInResult, SignOutReason};
    let states = [
        McpAuthState::None,
        McpAuthState::SignedOut { reason: None },
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::Expired),
        },
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::RefreshRefused),
        },
        McpAuthState::SigningIn,
        McpAuthState::SignedIn {
            expires_at: Some(T0),
            scopes: vec!["tools.read".into()],
        },
        McpAuthState::RefreshFailing {
            since: T0,
            retry_at: fleet_core::Timestamp(T0.0 + 30_000),
        },
    ];
    let outcomes = [
        McpSignInResult::Denied,
        McpSignInResult::StateMismatch,
        McpSignInResult::Expired,
        McpSignInResult::Cancelled,
        McpSignInResult::Replaced,
        McpSignInResult::ServerChanged,
        McpSignInResult::DiscoveryFailed {
            reason: "invalid_metadata".into(),
        },
        McpSignInResult::RegistrationFailed {
            reason: "registration_unavailable".into(),
        },
        McpSignInResult::ExchangeFailed { status: Some(400) },
        McpSignInResult::Storage,
    ];
    let mut lines = Vec::new();
    for state in states {
        let encoded = serde_json::to_string(&state).unwrap();
        assert_eq!(
            serde_json::from_str::<McpAuthState>(&encoded).unwrap(),
            state
        );
        lines.push(encoded);
    }
    for outcome in outcomes {
        let encoded = serde_json::to_string(&outcome).unwrap();
        assert_eq!(
            serde_json::from_str::<McpSignInResult>(&encoded).unwrap(),
            outcome
        );
        lines.push(encoded);
    }
    insta::assert_snapshot!("mcp_oauth_states_and_outcomes", lines.join("\n"));
    assert!(Manifest::current().has_feature(handshake::feature::MCP_SERVERS_OAUTH));
}

#[test]
fn canopy_account_states_and_outcomes() {
    use fleet_core::canopy::{
        CanopyAccountState, CanopyKeyCleanup, CanopySignInResult, CanopySignOutOptions,
        CanopySignOutReason, CanopySignedOut,
    };

    let states = [
        CanopyAccountState::SignedOut { reason: None },
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable),
        },
        CanopyAccountState::SigningIn {
            attempt: fleet_core::CanopySignInId::from_uuid(uuid::Uuid::from_u128(0x0a0a)),
            expires_at: fleet_core::Timestamp(T0.0 + 600_000),
        },
        canopy_account().state,
    ];
    let outcomes = [
        CanopySignInResult::SignedIn {
            account: Box::new(canopy_account()),
            cleanup: None,
        },
        CanopySignInResult::Denied,
        CanopySignInResult::StateMismatch,
        CanopySignInResult::Expired,
        CanopySignInResult::Cancelled,
        CanopySignInResult::Replaced,
        CanopySignInResult::ExchangeFailed {
            status: Some(400),
            cleanup: None,
        },
        CanopySignInResult::StorageUnavailable { cleanup: None },
        CanopySignInResult::StorageFailed { cleanup: None },
    ];
    let signed_out = [
        CanopySignedOut {
            revoked: true,
            error: None,
        },
        CanopySignedOut {
            revoked: false,
            error: Some("revoke_failed".into()),
        },
    ];

    let mut lines = Vec::new();
    for state in states {
        let encoded = serde_json::to_string(&state).unwrap();
        assert_eq!(
            serde_json::from_str::<CanopyAccountState>(&encoded).unwrap(),
            state
        );
        lines.push(encoded);
    }
    for outcome in outcomes {
        let encoded = serde_json::to_string(&outcome).unwrap();
        assert_eq!(
            serde_json::from_str::<CanopySignInResult>(&encoded).unwrap(),
            outcome
        );
        lines.push(encoded);
    }
    for outcome in signed_out {
        let encoded = serde_json::to_string(&outcome).unwrap();
        assert_eq!(
            serde_json::from_str::<CanopySignedOut>(&encoded).unwrap(),
            outcome
        );
        lines.push(encoded);
    }
    // Additive cleanup reports: older answers above decode with none.
    let cleanup = |revoked: bool| {
        Some(CanopyKeyCleanup {
            revoked,
            error: (!revoked).then(|| "network".into()),
            key_name: "Fleet (example.test)".into(),
            unrevoked_key_ids: if revoked {
                Vec::new()
            } else {
                vec!["key_0".into()]
            },
        })
    };
    let cleanups = [
        CanopySignInResult::SignedIn {
            account: Box::new(canopy_account()),
            cleanup: cleanup(false),
        },
        CanopySignInResult::ExchangeFailed {
            status: None,
            cleanup: cleanup(true),
        },
        CanopySignInResult::StorageUnavailable {
            cleanup: cleanup(false),
        },
        CanopySignInResult::StorageFailed {
            cleanup: cleanup(false),
        },
    ];
    for outcome in cleanups {
        let encoded = serde_json::to_string(&outcome).unwrap();
        assert_eq!(
            serde_json::from_str::<CanopySignInResult>(&encoded).unwrap(),
            outcome
        );
        lines.push(encoded);
    }
    // An older client's `canopy_sign_out` has no params; `force` is additive.
    assert!(matches!(
        serde_json::from_str::<RequestBody>(r#"{"method":"canopy_sign_out"}"#).unwrap(),
        RequestBody::CanopySignOut(None)
    ));
    let forced = serde_json::to_string(&RequestBody::CanopySignOut(Some(CanopySignOutOptions {
        force: true,
    })))
    .unwrap();
    assert!(matches!(
        serde_json::from_str::<RequestBody>(&forced).unwrap(),
        RequestBody::CanopySignOut(Some(CanopySignOutOptions { force: true }))
    ));
    lines.push(forced);
    insta::assert_snapshot!("canopy_account_states_and_outcomes", lines.join("\n"));
}

#[test]
fn canopy_account_change_is_additive_and_forward_compatible() {
    use fleet_core::canopy::{CanopyAccountChange, CanopyChangeKind};

    let account = canopy_account();
    let encoded = serde_json::to_value(&account).unwrap();
    assert!(encoded.get("last_change").is_none());

    let mut old_answer =
        serde_json::to_value(ResponseBody::CanopyAccount(account.clone())).unwrap();
    old_answer["data"]
        .as_object_mut()
        .unwrap()
        .remove("last_change");
    let ResponseBody::CanopyAccount(decoded) = serde_json::from_value(old_answer).unwrap() else {
        panic!("Canopy account answer");
    };
    assert_eq!(decoded, account);

    let mut newer_answer = serde_json::to_value(ResponseBody::CanopyAccount(account)).unwrap();
    newer_answer["data"]["last_change"] = serde_json::json!({
        "seq": 1,
        "kind": "future_change",
        "at": T0,
    });
    let ResponseBody::CanopyAccount(decoded) = serde_json::from_value(newer_answer).unwrap() else {
        panic!("Canopy account answer");
    };
    assert_eq!(
        decoded.last_change,
        Some(CanopyAccountChange {
            seq: 1,
            kind: CanopyChangeKind::Unknown,
            account: None,
            previous: None,
            at: T0,
        })
    );
}

#[test]
fn send_options_are_additive_and_round_trip_in_both_codecs() {
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy, SessionStateKind};
    let legacy = serde_json::json!({"method":"send_turn", "params":{"session":session_id(), "input":{"content":[]}}});
    let request: RequestBody = serde_json::from_value(legacy.clone()).unwrap();
    assert!(
        matches!(&request, RequestBody::SendTurn { options, if_busy: SendTurnIfBusy::Queue, .. } if options == &SendOptions::default())
    );
    assert_eq!(serde_json::to_value(&request).unwrap(), legacy);
    let checked = RequestBody::SendTurn {
        if_busy: SendTurnIfBusy::Reject,
        session: session_id(),
        input: TurnInput::text("guidance"),
        options: SendOptions {
            if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Running]),
            steer: true,
        },
        source_label: None,
    };
    assert_eq!(
        serde_json::to_value(&checked).unwrap()["params"]["if_busy"],
        "reject"
    );
    round_trip(&ClientMessage::Request(Request::new(1, checked)));
    for options in [
        SendOptions {
            if_state: Some(vec![]),
            steer: false,
        },
        SendOptions {
            if_state: Some(vec![SessionStateKind::Unknown]),
            steer: true,
        },
        SendOptions {
            if_state: Some(vec![SessionStateKind::Running]),
            steer: false,
        },
        SendOptions {
            if_state: Some(vec![SessionStateKind::AwaitingApproval]),
            steer: false,
        },
    ] {
        assert!(options.validate().is_err(), "{options:?}");
    }
}

#[test]
fn unsupported_delivery_features_are_optional_typed_error_details() {
    let old = serde_json::json!({"code":"unsupported", "message":"cannot resume"});
    let legacy: ProtoError = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(legacy.unsupported_feature, None);
    assert_eq!(serde_json::to_value(legacy).unwrap(), old);
    let error = ProtoError::unsupported("cannot steer").with_unsupported_feature("steer_mid_turn");
    assert_eq!(
        serde_json::to_value(&error).unwrap()["unsupported_feature"],
        "steer_mid_turn"
    );
    round_trip(&ServerMessage::Response(Response::err(1, error)));
}

#[test]
fn refused_project_removal_wire_contract() {
    use fleet_core::model::{LocalWork, LocalWorkKind};
    let (id, force) = (project_id(), true);
    let request = serde_json::to_value(RequestBody::RemoveProject { id, force }).unwrap();
    assert_eq!(request["params"]["force"], true);
    let mut error = ProtoError::conflict("not removed");
    error.local_work.push(LocalWork {
        kind: LocalWorkKind::Branch,
        name: "fleet/a".into(),
        commits: 2,
    });
    assert_eq!(
        serde_json::to_value(&error).unwrap()["local_work"],
        serde_json::json!([{"kind": "branch", "name": "fleet/a", "commits": 2}])
    );
    round_trip(&ServerMessage::Response(Response::err(1, error)));
}

#[test]
fn worktree_base_branch_wire_contract() {
    let plain = worktree();
    let old = serde_json::to_value(&plain).unwrap();
    assert!(old.get("base_branch").is_none());
    let old: fleet_core::model::Worktree = serde_json::from_value(old).unwrap();
    assert_eq!(old.base_branch, None);
    round_trip(&old);
    let tracked = fleet_core::model::Worktree {
        base_branch: Some("feature/parent".into()),
        ..plain
    };
    assert_eq!(
        serde_json::to_value(&tracked).unwrap()["base_branch"],
        "feature/parent"
    );
    round_trip(&tracked);
    let upsert = ServerMessage::Event(EventEnvelope {
        sub: SubscriptionId(5),
        cursor: cursor(),
        body: EventBody::WorktreeUpserted(tracked),
    });
    round_trip(&upsert);
    let replay: ServerMessage = serde_json::from_str(&json(&upsert)).unwrap();
    let ServerMessage::Event(EventEnvelope {
        body: EventBody::WorktreeUpserted(row),
        ..
    }) = replay
    else {
        panic!("worktree upsert replay");
    };
    assert_eq!(row.base_branch.as_deref(), Some("feature/parent"));
    let id = fleet_core::WorktreeId::new();
    for (method, params) in [
        ("get_worktree_base", serde_json::json!({"id": id})),
        (
            "set_worktree_base",
            serde_json::json!({"id": id, "base_branch": "feature/parent"}),
        ),
        (
            "set_worktree_base",
            serde_json::json!({"id": id, "base_branch": null}),
        ),
    ] {
        let wire = serde_json::json!({"method": method, "params": params});
        let body: fleet_protocol::RequestBody = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(body.method(), method);
        round_trip(&ClientMessage::Request(Request::new(1, body.clone())));
        assert_eq!(serde_json::to_value(body).unwrap(), wire);
    }
    assert!(
        serde_json::from_value::<RequestBody>(serde_json::json!({
            "method": "set_worktree_base", "params": {"id": id},
        }))
        .is_err(),
        "missing base_branch must not clear tracking"
    );
    for branch in [None, Some("feature/parent".into())] {
        let base = WorktreeBase {
            worktree: id,
            base_branch: branch,
            effective_base: Some("refs/heads/main".into()),
        };
        let value = serde_json::to_value(&base).unwrap();
        assert!(value.get("base_branch").is_some());
        round_trip(&ServerMessage::Response(Response::ok(
            1,
            ResponseBody::WorktreeBase(base),
        )));
    }
    assert!(fleet_protocol::Manifest::current().has_feature("worktree.base_branch"));
}

#[test]
fn lifecycle_items_preserve_timestamps_in_both_codecs_and_downgrade_for_old_clients() {
    use fleet_core::model::SessionState;
    use fleet_core::{ItemId, SessionEvent, SessionId, Timestamp};
    let session = SessionId::new();
    let at = Timestamp(1_794_330_065_123);
    let bodies = [
        ItemBody::SessionCreated { at },
        ItemBody::SessionState {
            at,
            previous: Some(SessionState::Idle),
            state: SessionState::Parked,
        },
        ItemBody::SessionState {
            at,
            previous: None,
            state: SessionState::Starting,
        },
    ];
    for body in bodies {
        let item = Item {
            id: ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: Some(42),
            body,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        round_trip(&item);
        assert_eq!(
            serde_json::to_value(&item).unwrap()["body"]["at"],
            1_794_330_065_123_i64
        );
        let event = EventBody::Session {
            project: None,
            event: SessionEvent {
                session,
                seq: 100,
                at,
                kind: EventKind::ItemUpserted { item: item.clone() },
            },
        };
        round_trip(&event);
        let legacy = event.downgraded_for_lifecycle().unwrap();
        round_trip(&legacy);
        let EventBody::Session { event: legacy, .. } = legacy else {
            panic!("session event")
        };
        assert_eq!((legacy.session, legacy.seq, legacy.at), (session, 100, at));
        let EventKind::ItemUpserted { item: legacy } = legacy.kind else {
            panic!("item event")
        };
        assert_eq!((legacy.id, legacy.order), (item.id, Some(42)));
        assert!(matches!(
            legacy.body,
            ItemBody::Message {
                role: Role::System,
                ..
            }
        ));
    }
    let first = serde_json::json!({"type":"session_state", "at":1000, "state":{"state":"idle"}});
    assert!(matches!(
        serde_json::from_value::<ItemBody>(first).unwrap(),
        ItemBody::SessionState { previous: None, .. }
    ));
}

#[test]
fn account_transitions_preserve_identity_time_and_full_ids_in_both_codecs() {
    use fleet_core::event::{AccountTransition, ContentBlock};
    use fleet_core::{ItemId, Timestamp};
    let item = Item {
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: Some(42),
        body: ItemBody::AccountTransition(AccountTransition {
            at: Timestamp(1_794_330_065_123),
            first_at: None,
            count: 1,
            connection: "cpa".into(),
            from: "9174096c12345678".into(),
            to: "1ffb267987654321".into(),
            from_label: None,
            to_label: None,
        }),
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    let mut coalesced = item.clone();
    if let ItemBody::AccountTransition(change) = &mut coalesced.body {
        change.first_at = Some(Timestamp(1_794_330_000_123));
        change.count = 200;
    }
    round_trip(&coalesced);
    let mut old = serde_json::to_value(&item.body).unwrap();
    old.as_object_mut().unwrap().remove("count");
    old.as_object_mut().unwrap().remove("first_at");
    let ItemBody::AccountTransition(old) = serde_json::from_value(old).unwrap() else {
        panic!()
    };
    assert_eq!(old.count, 1);
    assert_eq!(old.first_at, None);
    round_trip(&EventBody::Session {
        project: None,
        event: fleet_core::SessionEvent {
            session: session_id(),
            seq: 42,
            at: Timestamp(1_794_330_065_123),
            kind: EventKind::ItemUpserted {
                item: coalesced.clone(),
            },
        },
    });
    round_trip(&item);
    let body = serde_json::to_value(&item.body).unwrap();
    assert_eq!(body["type"], "account_transition");
    assert_eq!(body["at"], 1_794_330_065_123_i64);
    assert_eq!(body["from"], "9174096c12345678");
    assert_eq!(body["to"], "1ffb267987654321");
    assert!(body.get("to_label").is_none());
    let older = item.downgraded_account().unwrap();
    round_trip(&older);
    assert_eq!((older.id, older.order), (item.id, item.order));
    let ItemBody::Message {
        role: Role::System,
        content,
    } = older.body
    else {
        panic!()
    };
    let ContentBlock::Text { text } = &content[0] else {
        panic!()
    };
    assert!(
        text.contains("9174096c") && text.contains("1ffb2679") && text.contains("1794330065123")
    );
}

/// The `Session` row and the `update_session_settings` params as they were
/// before the harness handoff (`main` at 42c46c5a), frozen: an older daemon
/// or client reads with exactly these shapes. Nested types did not change.
mod pre_handoff {
    use std::path::PathBuf;

    use compact_str::CompactString;
    use fleet_core::background::BackgroundTask;
    use fleet_core::model::{
        HarnessRef, Interruption, LastTurn, ModelHold, NativeRef, PermissionMode, SessionState,
    };
    use fleet_core::{Change, EndpointId, ProjectId, SessionId, Timestamp, WorktreeId};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct Session {
        pub id: SessionId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub parent: Option<SessionId>,
        pub root: SessionId,
        pub depth: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub project_id: Option<ProjectId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub worktree_id: Option<WorktreeId>,
        pub cwd: PathBuf,
        pub harness: HarnessRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub model: Option<CompactString>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub reasoning_effort: Option<CompactString>,
        #[serde(default)]
        pub speed: fleet_core::SessionSpeed,
        pub permission_mode: PermissionMode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub endpoint: Option<EndpointId>,
        pub title: CompactString,
        pub state: SessionState,
        #[serde(default)]
        pub native: NativeRef,
        pub created_at: Timestamp,
        pub last_active_at: Timestamp,
        #[serde(default)]
        pub tab_order: i64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pub hidden: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub background: Vec<BackgroundTask>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub pending_plan: Option<fleet_core::plan::PendingPlan>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub mode_before_plan: Option<PermissionMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub authorized_mode: Option<PermissionMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub last_turn: Option<LastTurn>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub interrupted: Option<Box<Interruption>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub model_hold: Option<Box<ModelHold>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub checkout: Option<WorktreeId>,
    }

    /// The params of `update_session_settings` before `handoff`.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(super) struct SettingsParams {
        pub id: SessionId,
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        pub model: Change<CompactString>,
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        pub reasoning_effort: Change<CompactString>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub permission_mode: Option<PermissionMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub speed: Option<fleet_core::SessionSpeed>,
    }

    /// The method envelope, as `RequestBody` writes it.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "method", content = "params", rename_all = "snake_case")]
    pub(super) enum Request {
        UpdateSessionSettings(SettingsParams),
    }
}

/// Encodes `value` with the real wire codecs and decodes it as `B`.
fn across<A: Serialize, B: DeserializeOwned>(value: &A) -> [B; 2] {
    CODECS.map(|codec| {
        Frame::encode_message(codec, value)
            .unwrap()
            .decode_message::<B>()
            .unwrap_or_else(|e| panic!("{codec:?}: {e}"))
    })
}

#[test]
fn harness_handoff_records_are_additive_in_both_codecs() {
    use fleet_core::background::{BackgroundKind, BackgroundTask};
    use fleet_core::event::ContentBlock;
    use fleet_core::handoff::{
        EarlierConversation, Handoff, HandoffFailure, HarnessTransition, PendingHandoff,
        TransitionOutcome,
    };
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef};
    use fleet_core::{EndpointId, ItemId, Timestamp};
    let agy = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("agy".into()),
    };
    let route = EndpointId::new();

    // W1: an old row decodes in the new type, and the new type writes no new
    // key for it. (The frozen type predates pins too.)
    let old = fleet_core::model::Session {
        pinned: false,
        ..session()
    };
    let [frozen_json, frozen_pack]: [pre_handoff::Session; 2] = across(&old);
    assert_eq!(frozen_json, frozen_pack);
    let back: [fleet_core::model::Session; 2] = across(&frozen_json);
    for back in back {
        assert_eq!(back, old);
        assert_eq!((back.handoff, back.native_sign_in), (None, None));
    }
    let json = serde_json::to_value(&old).unwrap();
    assert!(json.get("handoff").is_none() && json.get("native_sign_in").is_none());
    let mut empty = session();
    empty.handoff = Some(Box::default());
    assert!(
        serde_json::to_value(&empty)
            .unwrap()
            .get("handoff")
            .is_none()
    );

    // W2: a populated new row survives both codecs in a stable shape, and an
    // old reader decodes it, keeping every field it knows.
    let pending_id = ItemId::new();
    let left_at = ItemId::new();
    let mut row = session();
    row.native_sign_in = Some(true);
    row.handoff = Some(Box::new(Handoff {
        pending: Some(PendingHandoff {
            id: pending_id,
            harness: agy.clone(),
            model: Some("gemini-3-pro".into()),
            reasoning_effort: Some("high".into()),
            force: true,
            covers: vec![ItemId::new()],
            requested_at: Timestamp(1_794_330_065_123),
        }),
        due: Some(left_at),
        due_sent: None,
        applying: Some(pending_id),
        stopped: vec![fleet_core::handoff::StoppedTask::of(&BackgroundTask::new(
            "bg1",
            BackgroundKind::Shell,
            "npm run dev",
        ))],
        rev: 3,
        earlier: vec![EarlierConversation {
            harness: HarnessRef::new(HarnessKind::Codex),
            native: NativeRef {
                id: Some("thread-1".into()),
                extra: serde_json::json!({"cwd": "/w"}),
            },
            endpoint: Some(route),
            left_at,
        }],
    }));
    round_trip(&row);
    let olds: [pre_handoff::Session; 2] = across(&row);
    let [expected, _] = across::<_, pre_handoff::Session>(&session());
    for old in olds {
        assert_eq!(old, expected, "an old reader keeps every field it knows");
    }
    let json = serde_json::to_value(&row).unwrap();
    assert_eq!(json["native_sign_in"], true);
    let handoff = &json["handoff"];
    assert_eq!(handoff["pending"]["harness"]["agent"], "agy");
    assert_eq!(handoff["pending"]["force"], true);
    assert_eq!(handoff["pending"]["id"], pending_id.to_string());
    assert_eq!(handoff["due"], left_at.to_string());
    assert_eq!(handoff["earlier"][0]["harness"]["kind"], "codex");
    assert_eq!(handoff["earlier"][0]["native"]["id"], "thread-1");
    assert_eq!(handoff["earlier"][0]["endpoint"], route.to_string());
    let unforced: PendingHandoff = serde_json::from_value(serde_json::json!({
        "id": pending_id.to_string(), "harness": {"kind": "codex"}, "requested_at": 1
    }))
    .unwrap();
    assert!(!unforced.force && unforced.model.is_none());

    // W3: an old request keeps its meaning in the new type; an old daemon
    // reads a new one and drops `handoff` (why clients gate on the feature).
    let old_request = pre_handoff::Request::UpdateSessionSettings(pre_handoff::SettingsParams {
        id: session_id(),
        model: fleet_core::Change::Set("opus".into()),
        reasoning_effort: fleet_core::Change::Keep,
        permission_mode: None,
        speed: None,
    });
    for request in across::<_, RequestBody>(&old_request) {
        assert!(matches!(
            request,
            RequestBody::UpdateSessionSettings { handoff: None, .. }
        ));
    }
    let new_request = RequestBody::UpdateSessionSettings {
        id: session_id(),
        model: fleet_core::Change::Set("opus".into()),
        reasoning_effort: fleet_core::Change::Keep,
        permission_mode: None,
        speed: None,
        handoff: Some(HandoffChange::Queue {
            harness: agy.clone(),
            force: true,
            covers: None,
        }),
    };
    round_trip(&new_request);
    for old in across::<_, pre_handoff::Request>(&new_request) {
        assert_eq!(old, old_request);
    }
    assert_eq!(
        serde_json::to_value(HandoffChange::Queue {
            harness: agy.clone(),
            force: true,
            covers: None
        })
        .unwrap(),
        serde_json::json!({"action": "queue", "harness": {"kind": "acp", "agent": "agy"}, "force": true})
    );
    assert_eq!(
        serde_json::to_value(HandoffChange::Cancel).unwrap(),
        serde_json::json!({"action": "cancel"})
    );

    // W4: the transition item, applied and failed, and its downgrade. A
    // failure is a fixed code: no raw error text reaches the store or a
    // client.
    let applied = Item {
        created_at: None,
        source: None,
        id: pending_id,
        turn: None,
        parent: None,
        native_id: None,
        order: Some(7),
        body: ItemBody::HarnessTransition(Box::new(HarnessTransition {
            at: Timestamp(1_794_330_065_123),
            from: HarnessRef::new(HarnessKind::Claude),
            from_model: Some("opus".into()),
            to: agy.clone(),
            to_model: Some("gemini-3-pro".into()),
            context_bytes: 4096,
            items_sent: 12,
            items_omitted: None,
            from_native: Some("claude-session".into()),
            resumed: true,
            impacted: vec![fleet_core::handoff::StoppedTask::of(&BackgroundTask::new(
                "bg1",
                BackgroundKind::Shell,
                "npm run dev",
            ))],
            rebuilt: false,
            outcome: TransitionOutcome::Applied,
        })),
        hosted_message_id: None,
    };
    let mut failed = applied.clone();
    if let ItemBody::HarnessTransition(t) = &mut failed.body {
        t.outcome = TransitionOutcome::Failed {
            code: HandoffFailure::SignIn,
        };
        t.items_omitted = Some(3);
        t.impacted.clear();
        t.resumed = false;
    }
    for item in [&applied, &failed] {
        round_trip(item);
    }
    let body = serde_json::to_value(&applied.body).unwrap();
    assert_eq!(body["type"], "harness_transition");
    assert_eq!(body["outcome"], serde_json::json!({"kind": "applied"}));
    // A stopped task is stored as kind, short id and start time, never the
    // task's text. A client built before `StoppedTask` reads a
    // `BackgroundTask` (whose description is required): it still decodes,
    // with the kind's name as the description.
    assert_eq!(body["impacted"][0]["id"], "bg1");
    assert_eq!(body["impacted"][0]["kind"], "shell");
    assert_eq!(body["impacted"][0]["description"], "shell", "{body}");
    assert!(!body.to_string().contains("npm run dev"), "{body}");
    let older: BackgroundTask = serde_json::from_value(body["impacted"][0].clone()).unwrap();
    assert_eq!(
        (older.id.as_str(), older.kind),
        ("bg1", BackgroundKind::Shell)
    );
    let packed = rmp_serde::to_vec_named(&applied.body).unwrap();
    let older: serde_json::Value = rmp_serde::from_slice(&packed).unwrap();
    serde_json::from_value::<BackgroundTask>(older["impacted"][0].clone()).unwrap();
    assert!(body.get("items_omitted").is_none());
    let body = serde_json::to_value(&failed.body).unwrap();
    assert_eq!(
        body["outcome"],
        serde_json::json!({"kind": "failed", "code": "sign_in"})
    );
    // A code newer than this build still decodes.
    let newer: TransitionOutcome =
        serde_json::from_value(serde_json::json!({"kind": "failed", "code": "quota"})).unwrap();
    assert_eq!(
        newer,
        TransitionOutcome::Failed {
            code: HandoffFailure::Other
        }
    );
    for (item, words) in [
        (
            &applied,
            &[
                "claude (opus)",
                "agy (gemini-3-pro)",
                "resumed",
                "stopped background work: 1 shell",
            ][..],
        ),
        (
            &failed,
            &["agy (gemini-3-pro) failed: the new harness could not sign in"][..],
        ),
    ] {
        let older = item.downgraded_handoff().unwrap();
        round_trip(&older);
        assert_eq!((older.id, older.order), (item.id, item.order));
        let ItemBody::Message {
            role: Role::System,
            content,
        } = older.body
        else {
            panic!()
        };
        let ContentBlock::Text { text } = &content[0] else {
            panic!()
        };
        for word in words {
            assert!(text.contains(word), "{text:?} lacks {word:?}");
        }
        assert!(
            !text.contains("npm run dev"),
            "no task description: {text:?}"
        );
        assert!(text.ends_with("1794330065123"));
    }
}

#[test]
fn token_usage_preserves_unknown_and_legacy_usage_in_both_codecs() {
    use fleet_core::event::{TurnOutcome, Usage};
    use fleet_core::usage::TokenUsage;
    #[derive(Deserialize)]
    struct OldUsage {
        input_tokens: u64,
        output_tokens: u64,
    }
    let old: Usage = serde_json::from_value(serde_json::json!({
        "scope": "turn", "input_tokens": 0, "output_tokens": 0,
        "cache_read_tokens": 0, "cache_write_tokens": 0
    }))
    .unwrap();
    assert!(
        old.tokens.is_none(),
        "legacy zeros are not measured counters"
    );
    let current = Usage {
        tokens: Some(Box::new(TokenUsage {
            input_tokens: Some(0),
            output_tokens: Some(12),
            reasoning_tokens: Some(5),
            input_includes_cache: Some(false),
            output_includes_reasoning: Some(true),
            model: Some("model-a".into()),
            effort: Some("high".into()),
            ..TokenUsage::default()
        })),
        ..old
    };
    round_trip(&current);
    let value = serde_json::to_value(&current).unwrap();
    assert_eq!(value["tokens"]["input_tokens"], 0);
    assert_eq!(
        value["tokens"]["cache_write_tokens"],
        serde_json::Value::Null
    );
    assert_eq!(value["tokens"]["context_window"], serde_json::Value::Null);
    assert_eq!(value["tokens"]["model"], "model-a");
    assert_eq!(value["tokens"]["input_includes_cache"], false);
    assert_eq!(value["tokens"]["output_includes_reasoning"], true);
    let native: TokenUsage = serde_json::from_value(serde_json::json!({
        "input_tokens": 7, "provider_account": "ignored"
    }))
    .unwrap();
    let native = serde_json::to_value(native).unwrap();
    assert_eq!(native["input_includes_cache"], serde_json::Value::Null);
    assert!(native.get("provider_account").is_none());
    for codec in CODECS {
        let frame = Frame::encode_message(codec, &current).unwrap();
        let legacy: OldUsage = frame.decode_message().unwrap();
        assert_eq!((legacy.input_tokens, legacy.output_tokens), (0, 0));
    }
    round_trip(&RequestBody::GetSessionUsage {
        session: SessionId::new(),
        page: PageRequest::first(7),
    });
    // A turn without an outcome encodes as before, and one from an older
    // daemon decodes with none.
    let open = TurnUsage {
        turn: fleet_core::TurnId::new(),
        started_at: fleet_core::Timestamp(1),
        ended_at: None,
        outcome: None,
        usage: None,
    };
    let plain = serde_json::to_value(&open).unwrap();
    assert!(plain.get("outcome").is_none(), "{plain}");
    assert_eq!(serde_json::from_value::<TurnUsage>(plain).unwrap(), open);
    let completed = TurnUsage {
        ended_at: Some(fleet_core::Timestamp(2)),
        outcome: Some(TurnOutcome::Completed),
        usage: current.tokens.clone(),
        ..open.clone()
    };
    let failed = TurnUsage {
        outcome: Some(TurnOutcome::Failed {
            message: "synthetic failure".into(),
            retryable: true,
        }),
        ..completed.clone()
    };
    assert_eq!(
        serde_json::to_value(&completed).unwrap()["outcome"],
        serde_json::json!({"outcome": "completed"})
    );
    assert_eq!(
        serde_json::to_value(&failed).unwrap()["outcome"],
        serde_json::json!({
            "outcome": "failed", "message": "synthetic failure", "retryable": true
        })
    );
    round_trip(&ResponseBody::SessionUsage(SessionUsage {
        total: current.tokens.as_deref().unwrap().clone(),
        recorded_turns: 3,
        reported_turns: 2,
        turns: Page::last(vec![completed, failed, open]),
    }));
}

#[test]
fn remote_question_counts_and_item_times_are_additive() {
    use fleet_core::event::TurnOutcome;

    // A row without the new field encodes as before, and a row from an
    // older daemon decodes with none.
    let plain = serde_json::to_value(session()).unwrap();
    assert!(plain.get("open_questions").is_none(), "{plain}");
    let back: fleet_core::model::Session = serde_json::from_value(plain).unwrap();
    assert_eq!(back.open_questions, 0);
    let row = fleet_core::model::Session {
        open_questions: 2,
        ..session()
    };
    let json = serde_json::to_value(&row).unwrap();
    assert_eq!(json["open_questions"], 2);
    round_trip(&EventBody::SessionUpserted(row));

    // An item's creation time is present only when known.
    let item = Item {
        id: item_id(),
        turn: Some(turn_id()),
        body: ItemBody::TurnEnd(TurnOutcome::Completed),
        native_id: None,
        parent: None,
        order: Some(3),
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    let timeless = serde_json::to_value(&item).unwrap();
    assert!(timeless.get("created_at").is_none(), "{timeless}");
    let back: Item = serde_json::from_value(timeless).unwrap();
    assert_eq!(back.created_at, None);
    let timed = Item {
        created_at: Some(T0),
        ..item
    };
    assert_eq!(serde_json::to_value(&timed).unwrap()["created_at"], T0.0);
    round_trip(&timed);
}

#[test]
fn challenge_server_proofs_are_additive_and_domain_separated() {
    let (cn, sn, inst, pid) = (
        Nonce([0x11; 32]),
        Nonce([0x22; 32]),
        Nonce([0x33; 32]),
        4242,
    );
    let key = b"shared-key-for-domain-separation-test";

    // Older Hello and Challenge payloads without the new fields decode as None.
    let h_json = serde_json::json!({
        "type": "hello",
        "data": {
            "protocol": { "min": 1, "max": 1 },
            "codec": "msgpack",
            "client": { "kind": "cli", "name": "fleet", "version": "0.1.0" }
        }
    });
    let ClientMessage::Hello(h) = serde_json::from_value(h_json).unwrap() else {
        panic!("expected Hello");
    };
    assert_eq!((h.client_nonce, h.session), (None, None));
    let h_mp = rmp_serde::to_vec_named(&ClientMessage::Hello(h.clone())).unwrap();
    assert_eq!(
        rmp_serde::from_slice::<ClientMessage>(&h_mp).unwrap(),
        ClientMessage::Hello(h)
    );

    let c_json = serde_json::json!({
        "type": "challenge",
        "data": { "nonce": sn, "server_protocol": { "min": 1, "max": 1 } }
    });
    let ServerMessage::Challenge(c) = serde_json::from_value(c_json).unwrap() else {
        panic!("expected Challenge");
    };
    assert_eq!(
        (
            c.daemon_pid,
            c.instance_id,
            c.server_proof,
            c.session_server_proof,
            c.remote_server_proof
        ),
        (None, None, None, None, None)
    );
    let c_mp = rmp_serde::to_vec_named(&ServerMessage::Challenge(c.clone())).unwrap();
    assert_eq!(
        rmp_serde::from_slice::<ServerMessage>(&c_mp).unwrap(),
        ServerMessage::Challenge(c)
    );

    // Populated fields round-trip in JSON and MessagePack.
    let tp = server_token_proof(key, &cn, &sn, pid, &inst);
    let sp = server_session_proof(key, &cn, &sn, pid);
    let rp = server_remote_proof(key, &cn, &sn, pid);
    round_trip(&ClientMessage::Hello(Hello {
        protocol: ProtocolRange::CURRENT,
        codec: Codec::MessagePack,
        client: ClientInfo {
            kind: ClientKind::Cli,
            name: "fleet".into(),
            version: "0.1.0".into(),
        },
        features: Vec::new(),
        client_nonce: Some(cn),
        session: Some(session_id()),
    }));
    round_trip(&ServerMessage::Challenge(Challenge {
        nonce: sn,
        server_protocol: ProtocolRange::CURRENT,
        daemon_pid: Some(pid),
        instance_id: Some(inst),
        server_proof: Some(tp),
        session_server_proof: Some(sp),
        remote_server_proof: Some(rp),
    }));

    // Proofs verify only in their own domain and with exact inputs.
    let (cn2, sn2) = (Nonce([0x55; 32]), Nonce([0x66; 32]));
    assert!(verify_server_token_proof(key, &cn, &sn, pid, &inst, &tp));
    assert!(verify_server_session_proof(key, &cn, &sn, pid, &sp));
    assert!(verify_server_remote_proof(key, &cn, &sn, pid, &rp));
    assert!(!verify_server_token_proof(key, &cn2, &sn, pid, &inst, &tp));
    assert!(!verify_server_token_proof(key, &cn, &sn2, pid, &inst, &tp));
    assert!(!verify_server_session_proof(key, &cn2, &sn, pid, &sp));
    assert!(!verify_server_session_proof(key, &cn, &sn2, pid, &sp));
    assert!(!verify_server_remote_proof(key, &cn2, &sn, pid, &rp));
    assert!(!verify_server_remote_proof(key, &cn, &sn2, pid, &rp));
    let cp = Proof::compute(key, &sn);
    assert!(!tp.verify(key, &sn) && !sp.verify(key, &sn) && !rp.verify(key, &sn));
    assert!(!verify_server_token_proof(key, &cn, &sn, pid, &inst, &cp));
    assert!(!verify_server_session_proof(key, &cn, &sn, pid, &tp));
    assert!(!verify_server_remote_proof(key, &cn, &sn, pid, &tp));
    assert!(!verify_server_remote_proof(key, &cn, &sn, pid, &sp));
    assert!(!verify_server_token_proof(
        key,
        &cn,
        &sn,
        pid + 1,
        &inst,
        &tp
    ));
    assert!(!verify_server_token_proof(
        key,
        &cn,
        &sn,
        pid,
        &Nonce([0x44; 32]),
        &tp
    ));

    let rs = RemoteSecret::generate();
    let rsp = rs.server_proof(&cn, &sn, pid);
    assert!(rs.verify_server_proof(&cn, &sn, pid, &rsp));
    assert!(!rs.verify_server_proof(&cn2, &sn, pid, &rsp));
    assert!(!rs.verify_server_proof(&cn, &sn2, pid, &rsp));
    assert!(!rs.verify(&sn, &rsp));
    assert!(!rs.verify_server_proof(&cn, &sn, pid, &rs.proof(&sn)));
}
