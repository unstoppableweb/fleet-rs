use bytes::BytesMut;
use data_encoding::{BASE64, HEXLOWER};
use fleet_protocol::{Codec, Frame, FrameCodec};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::codec::{Decoder, Encoder};

use super::serve;

const GUEST: &[u8] = include_bytes!("../fixtures/guest.wasm");
const SOURCE: &str = include_str!("../fixtures/guest.wat");
const REFUSED: &[u8] = include_bytes!("../fixtures/refused.wasm");

fn exchange(requests: &[Value]) -> Vec<Value> {
    let mut codec = FrameCodec::with_max_frame_len(1024 * 1024);
    let mut input = BytesMut::new();
    for (id, request) in requests.iter().enumerate() {
        let request = json!({"id": id, "request": request});
        let frame = Frame::new(Codec::Json, serde_json::to_vec(&request).unwrap().into());
        codec.encode(frame, &mut input).unwrap();
    }
    let mut output = Vec::new();
    serve(&input[..], &mut output).unwrap();
    let mut bytes = BytesMut::from(&output[..]);
    let mut replies = Vec::new();
    while let Some(frame) = codec.decode_eof(&mut bytes).unwrap() {
        assert_eq!(frame.codec, Codec::Json);
        let mut answer: Value = serde_json::from_slice(&frame.payload).unwrap();
        let expected = json!({"id": replies.len(), "reply": answer["reply"]});
        assert_eq!(answer, expected);
        replies.push(answer["reply"].take());
    }
    assert_eq!(replies.len(), requests.len());
    replies
}

fn upload(component: &[u8]) -> Vec<Value> {
    vec![
        json!({"op":"begin", "size":component.len(), "sha256":HEXLOWER.encode(&Sha256::digest(component))}),
        json!({"op":"chunk", "data":BASE64.encode(component)}),
        json!({"op":"compile"}),
    ]
}

#[test]
fn checklist_keeps_the_last_twenty_completions_across_opens() {
    let bytes = include_bytes!("../../../examples/extensions/checklist/extension.wasm");
    let runtime = super::Runtime::compile(bytes)
        .map_err(|err| json!(err))
        .unwrap();
    let mut worker = super::Worker::Ready(runtime);
    let mut buffer = vec![0; super::MAX_FRAME - 1];
    let mut send = |request: Value| {
        let reply = worker
            .handle(serde_json::from_value(request).unwrap())
            .map_err(|err| json!(err))
            .unwrap();
        let bytes = super::encode(1, &reply, &mut buffer, &mut worker).unwrap();
        serde_json::from_slice::<Value>(&bytes).unwrap()["reply"].take()
    };
    let scope = json!({"session":1,"activation":1});
    let mut state = Value::Null;
    let mut run = |request: Value| {
        send(json!({"op":"open","scope":scope,"saved":true}));
        if !state.is_null() {
            send(json!({"op":"restore","scope":scope,"offset":0,"data":state,"last":true}));
        }
        let output = send(request)["output"].take();
        if output == "event" || output["tool"]["Ok"].is_string() {
            let snapshot = send(json!({"op":"snapshot","scope":scope,"offset":0}));
            assert_eq!(snapshot["last"], true);
            state = snapshot["data"].clone();
        }
        send(json!({"op":"close","scope":scope}));
        (output, state.clone())
    };
    let tool = |name: &str, args: Value| {
        json!({"op":"invoke","scope":scope,
        "operation":{"op":"call-tool","name":name,"arguments_json":args.to_string()}})
    };
    let add = |text: &str| tool("add", json!({"text":text}));
    let list = || tool("list", json!({}));
    let render = || json!({"op":"invoke","scope":scope,"operation":{"op":"render","tab":"main"}});
    assert_eq!(run(render()).0["panel"], json!([]));
    assert_eq!(run(list()).1, BASE64.encode(b"[]"));
    for text in ["bad\nline", "\u{85}", &"é".repeat(251)] {
        assert!(run(add(text)).0["tool"]["Err"].is_string());
    }
    let hidden = "\u{200b}\u{200c}\u{200d}\u{2060}\u{feff}";
    assert!(run(add(hidden)).0["tool"]["Err"].is_string());
    let original = format!("fi{hidden}rst");
    let first = run(add(&original)).1;
    let (duplicate, unchanged) = run(add("first"));
    assert!(duplicate["tool"]["Ok"].is_string());
    assert_eq!(unchanged, first);
    run(add("second"));
    let panel = run(render()).0["panel"].take();
    assert_eq!(panel[1]["element"]["Text"], original);
    assert_eq!(panel[2]["parent"], panel[0]["id"]);
    let button = &panel[2]["element"]["Button"];
    assert_eq!(button["label"], "Done");
    let handle = u32::try_from(button["handle"].as_u64().unwrap()).unwrap();
    let finished = run(event(handle)).1;
    assert_eq!(run(event(handle)).1, finished);
    let panel = run(render()).0["panel"].take();
    assert_eq!(panel[1]["element"]["Text"], "second");
    assert_eq!(panel[3]["element"]["Text"], format!("Done: {original}"));
    assert_eq!(panel.as_array().unwrap().len(), 4);
    let mut done = Vec::new();
    for index in 0..20 {
        let text = format!("{index:03}{}", "\\".repeat(497));
        run(add(&text));
        done.insert(0, text);
        let current = run(render()).0["panel"][5]["element"]["Button"]["handle"]
            .as_u64()
            .unwrap();
        run(event(u32::try_from(current).unwrap()));
    }
    let reopened = run(add(&original)).1;
    assert_eq!(run(event(handle)).1, reopened);
    let mut open = vec!["second".to_owned(), original];
    for index in 2..100 {
        let text = format!("{}{index:03}", "\"".repeat(497));
        assert!(run(add(&text)).0["tool"]["Ok"].is_string());
        open.push(text);
    }
    assert!(run(add("overflow")).0["tool"]["Err"].is_string());
    assert_eq!(run(render()).0["panel"].as_array().unwrap().len(), 320);
    let (reply, full) = run(list());
    let items: Value = serde_json::from_str(reply["tool"]["Ok"].as_str().unwrap()).unwrap();
    assert_eq!(items, json!({"open":open,"done":done}));
    assert_eq!(run(add("second")).1, full);
    assert_eq!(run(event(handle)).1, full);
}

#[test]
fn saved_world_transfers_a_full_list_and_checks_offsets() {
    let bytes = wat::parse_str(include_str!("../fixtures/state.wat")).unwrap();
    let mut requests = upload(&bytes);
    let scope = json!({"session":1,"activation":1});
    requests.push(json!({"op":"open","scope":scope,"saved":true}));
    let mut pieces = Vec::new();
    for index in 0..8 {
        let data = BASE64.encode(&vec![index; 131_072]);
        requests.push(json!({"op":"restore","scope":scope,"offset":usize::from(index)*131_072,"data":data,"last":index==7}));
        pieces.push(data);
    }
    requests.push(call(1, 1));
    for index in 0..8 {
        requests.push(json!({"op":"snapshot","scope":scope,"offset":index*131_072}));
    }
    requests.push(json!({"op":"snapshot","scope":scope,"offset":131_072}));
    let replies = exchange(&requests);
    assert!(
        replies[3..12].iter().all(|reply| reply["ok"] == true),
        "{:?}",
        &replies[3..12]
    );
    pieces[0] = BASE64.encode(&[&[1_u8][..], &vec![0; 131_071]].concat());
    for (index, data) in pieces.iter().enumerate() {
        assert_eq!(
            replies[4 + index],
            json!({"scope":scope,"offset":index*131_072,"ok":true})
        );
        assert_eq!(
            replies[13 + index],
            json!({"scope":scope,"offset":index*131_072,"data":data,"last":index==7})
        );
    }
    assert_eq!(replies[21]["error"], "protocol");
}

#[test]
fn saved_world_requires_both_exports_and_complete_pieces() {
    let scope = json!({"session":1,"activation":1});
    let start = json!({"op":"open","scope":scope,"saved":true});
    let mut plain = upload(GUEST);
    plain.push(start.clone());
    assert_eq!(exchange(&plain)[3]["error"], "instantiate");
    let bytes = wat::parse_str(include_str!("../fixtures/state.wat")).unwrap();
    let mut requests = upload(&bytes);
    requests.push(start);
    requests.push(json!({"op":"restore","scope":scope,"offset":0,"data":"MQ==","last":false}));
    requests.push(call(1, 1));
    let replies = exchange(&requests);
    assert_eq!(replies[4]["error"], "protocol");
    assert_eq!(replies[5]["error"], "protocol");
    for export in ["restore", "snapshot"] {
        let source = STATE.replace(
            &format!("(func (export \"{export}\") (param \"offset\""),
            "(func (export \"other\") (param \"offset\"",
        );
        assert_eq!(saved(&source, [])[0]["error"], "instantiate", "{export}");
    }
}

const STATE: &str = include_str!("../fixtures/state.wat");

fn saved(source: &str, steps: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut requests = upload(&wat::parse_str(source).unwrap());
    let mut start = open(1, 1);
    start["saved"] = json!(true);
    requests.push(start);
    for mut step in steps {
        if step["scope"].is_null() {
            step["scope"] = open(1, 1)["scope"].take();
        }
        requests.push(step);
    }
    exchange(&requests).split_off(3)
}

#[test]
fn saved_transfers_refuse_bad_offsets_sizes_and_failed_tools() {
    let piece = |size, last| json!({"op":"restore","offset":0,"data":BASE64.encode(&vec![0;size]),"last":last});
    let fetch = json!({"op":"snapshot","offset":0});
    let first = piece(131_072, false);
    let replies = saved(STATE, [first.clone(), first.clone()]);
    assert_eq!(replies[1]["ok"], true);
    assert_eq!(replies[2]["error"], "protocol");
    let replies = saved(
        STATE,
        [
            first,
            json!({"op":"restore","offset":131_072,"data":"MQ==","last":true}),
            call(1, 1),
            fetch.clone(),
            fetch.clone(),
        ],
    );
    assert_eq!(replies[4]["last"], false);
    assert_eq!(replies[5]["error"], "protocol");
    assert_eq!(
        saved(STATE, [piece(131_073, true)])[1]["error"],
        "state_size"
    );
    let mut large = call(1, 1);
    large["operation"]["arguments_json"] = json!(r#"{"x":1}"#);
    let replies = saved(
        STATE,
        std::iter::once(large)
            .chain((0..8).map(|index| json!({"op":"snapshot","offset":index*131_072}))),
    );
    assert_eq!(replies[8]["last"], false);
    assert_eq!(replies[9]["error"], "state_size");
    let failed = STATE.replace(
        "      i32.const 0)",
        "      (i32.store8 (i32.const 0) (i32.const 1)) i32.const 0)",
    );
    let replies = saved(&failed, [call(1, 1), fetch]);
    assert_eq!(replies[1]["output"]["tool"]["Err"], "1");
    assert_eq!(replies[2]["error"], "protocol");
}

#[test]
fn saved_output_overflow_forbids_a_snapshot_but_allows_close() {
    let source = STATE.replace(
        "      i32.const 0)",
        "      (i32.store (i32.const 8) (i32.const 200000)) i32.const 0)",
    );
    let replies = saved(
        &source,
        [
            call(1, 1),
            json!({"op":"snapshot","offset":0}),
            json!({"op":"close"}),
        ],
    );
    assert_eq!(replies[1]["error"], "output");
    assert_eq!(replies[2]["error"], "protocol");
    assert_eq!(replies[3]["ok"], true);
}

#[test]
fn saved_traps_discard_only_the_failed_store() {
    let restore = json!({"op":"restore","offset":0,"data":"IQ==","last":true});
    let fetch = json!({"op":"snapshot","offset":0});
    let close = json!({"op":"close"});
    let replies = saved(STATE, [restore.clone(), close.clone()]);
    assert_eq!(replies[1]["error"], "state_invalid");
    assert_eq!(replies[2]["ok"], true);
    for (at, steps) in [
        ("(memory.copy", vec![restore]),
        ("(local.set $left", vec![call(1, 1), fetch]),
    ] {
        let source = STATE.replace(at, &format!("unreachable {at}"));
        let replies = saved(
            &source,
            std::iter::once(open(2, 1))
                .chain(steps)
                .chain([close.clone(), call(2, 1)]),
        );
        let end = replies.len();
        assert_eq!(replies[end - 3]["error"], "trap");
        assert_eq!(replies[end - 2]["error"], "scope");
        assert_eq!(replies[end - 1]["output"]["tool"]["Ok"], "1");
    }
}

#[test]
fn saved_bad_snapshot_is_not_a_peer_protocol_error() {
    let source = STATE
        .replace(
            "(i32.le_u (local.get $left) (i32.const 131072))",
            "(i32.const 0)",
        )
        .replace(
            "(select (local.get $left) (i32.const 131072) (i32.load8_u (i32.const 24)))",
            "(local.get $left)",
        );
    for (length, offset) in [(1, 0), (131_072, 131_072)] {
        let guest = source.replace(
            "(global $len (mut i32) (i32.const 1))",
            &format!("(global $len (mut i32) (i32.const {length}))"),
        );
        let mut steps = vec![open(2, 1), call(1, 1)];
        if offset != 0 {
            steps.push(json!({"op":"snapshot","offset":0}));
        }
        steps.extend([json!({"op":"snapshot","offset":offset}), call(2, 1)]);
        let replies = saved(&guest, steps);
        assert_eq!(replies[replies.len() - 2]["error"], "state_invalid");
        assert_eq!(replies.last().unwrap()["output"]["tool"]["Ok"], "1");
    }
}

#[test]
fn refuses_a_non_world_import() {
    assert_eq!(exchange(&upload(REFUSED))[2], json!({"error":"import"}));
}

#[test]
fn fixtures_match_their_sources_and_digests() {
    assert_eq!(wat::parse_str(SOURCE).unwrap(), GUEST);
    assert_eq!(
        wat::parse_str(include_str!("../fixtures/refused.wat")).unwrap(),
        REFUSED
    );
    let digest = |bytes: &[u8]| HEXLOWER.encode(&Sha256::digest(bytes));
    assert_eq!(
        include_str!("../fixtures/SHA256SUMS"),
        format!(
            "{}  guest.wasm\n{}  refused.wasm\n",
            digest(GUEST),
            digest(REFUSED)
        )
    );
}

fn open(session: u64, activation: u64) -> Value {
    json!({"op":"open", "scope":{"session":session, "activation":activation}})
}

fn call(session: u64, activation: u64) -> Value {
    json!({"op":"invoke", "scope":{"session":session, "activation":activation},
        "operation":{"op":"call-tool", "name":"read", "arguments_json":"{}"}})
}

fn event(handle: u32) -> Value {
    json!({"op":"invoke", "scope":{"session":1, "activation":1},
        "operation":{"op":"on-event", "tab":"main", "handle":handle}})
}

#[test]
fn scopes_state_and_invalidation_to_session_and_activation() {
    let mut requests = upload(GUEST);
    requests.extend([
        open(1, 1),
        open(2, 1),
        open(1, 2),
        event(7),
        call(1, 1),
        call(2, 1),
        call(1, 2),
        json!({"op":"invoke", "scope":{"session":1, "activation":1},
            "operation":{"op":"render", "tab":"main"}}),
        open(1, 1),
        open(3, 1),
        open(4, 1),
        json!({"op":"close", "scope":{"session":1, "activation":1}}),
        call(1, 1),
        open(1, 1),
        call(1, 1),
    ]);
    let replies = exchange(&requests);
    assert!(
        replies[..6]
            .iter()
            .all(|reply| *reply == json!({"ok":true}))
    );
    assert_eq!(replies[6], json!({"output":"event", "invalidated":true}));
    let read = |value: &str| json!({"output":{"tool":{"Ok": value}}, "invalidated":false});
    assert_eq!(replies[7..10], [read("7"), read("0"), read("0")]);
    assert_eq!(replies[10]["output"]["panel"][0]["element"]["Text"], "7");
    assert_eq!(replies[11], json!({"error":"scope"}));
    assert_eq!(replies[13], json!({"error":"capacity"}));
    assert_eq!(replies[15], json!({"error":"scope"}));
    assert_eq!(replies[17], read("0"));
}

#[test]
fn traps_loops_and_memory_growth_discard_only_the_failed_store() {
    let mut requests = upload(GUEST);
    requests.push(open(2, 1));
    for handle in [10, 11, 12] {
        requests.extend([open(1, 1), event(handle), call(1, 1), call(2, 1)]);
    }
    for replies in exchange(&requests)[4..].as_chunks::<4>().0 {
        assert_eq!(replies[0], json!({"ok":true}));
        assert_eq!(replies[1], json!({"error":"trap"}));
        assert_eq!(replies[2], json!({"error":"scope"}));
        assert_eq!(replies[3]["output"]["tool"]["Ok"], "0");
    }
}

#[test]
fn limits_apply_before_guest_start() {
    for replacement in [
        "(memory (export \"memory\") 1025)",
        "(memory (export \"memory\") 1) (memory 1)",
        "(memory (export \"memory\") 1) (func $start (loop $spin br $spin)) (start $start)",
    ] {
        let guest =
            wat::parse_str(SOURCE.replace("(memory (export \"memory\") 1)", replacement)).unwrap();
        let mut requests = upload(&guest);
        requests.push(open(1, 1));
        assert_eq!(exchange(&requests)[3], json!({"error":"instantiate"}));
    }
}

#[test]
fn upload_is_ordered_bounded_and_single_use() {
    let mut requests = upload(GUEST);
    let (first, second) = GUEST.split_at(20);
    requests[1]["data"] = json!(BASE64.encode(second));
    requests.insert(1, json!({"op":"chunk", "data":BASE64.encode(first)}));
    requests.push(requests[0].clone());
    let replies = exchange(&requests);
    assert_eq!(replies[3], json!({"ok":true}));
    assert_eq!(replies[4], json!({"error":"protocol"}));
    for size in [0, 16 * 1024 * 1024 + 1] {
        requests[0]["size"] = json!(size);
        assert_eq!(exchange(&requests[..1])[0], json!({"error":"size"}));
    }
    requests[0]["size"] = json!(21);
    let replies = exchange(&requests);
    assert_eq!(replies[2], json!({"error":"size"}));
    assert_eq!(replies[3], json!({"error":"size"}));
}

#[test]
fn checks_digest_before_compilation() {
    let mut requests = upload(b"not a component");
    requests[0]["sha256"] = json!("00".repeat(32));
    assert_eq!(exchange(&requests)[2], json!({"error":"digest"}));
}

#[test]
fn enforces_the_one_mib_frame_limit_including_the_tag() {
    let mut output = Vec::new();
    let oversized = 1_048_577_u32.to_be_bytes();
    let error = serve(&oversized[..], &mut output).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(output.as_slice(), b"");

    let mut input = 1_048_576_u32.to_be_bytes().to_vec();
    input.push(Codec::TAG_JSON);
    let request = json!({"id": 7, "request": upload(GUEST)[0]});
    input.extend_from_slice(&serde_json::to_vec(&request).unwrap());
    input.resize(4 + 1_048_576, b' ');
    serve(&input[..], &mut output).unwrap();
    assert_eq!(&output[5..], br#"{"id":7,"reply":{"ok":true}}"#);
}

#[test]
fn a_request_without_an_id_ends_the_stream() {
    for payload in [
        "{}",
        r#"{"op":"compile"}"#,
        r#"{"id":1}"#,
        r#"[1,{"op":"compile"}]"#,
        r#"{"id":1,"request":{},"x":1}"#,
    ] {
        let mut input = BytesMut::new();
        let frame = Frame::new(Codec::Json, payload.as_bytes().to_vec().into());
        FrameCodec::new().encode(frame, &mut input).unwrap();
        let mut output = Vec::new();
        assert!(serve(&input[..], &mut output).is_err(), "{payload}");
        assert_eq!(output.as_slice(), b"");
    }
}

#[test]
fn rejects_truncated_or_non_json_frames() {
    for bytes in [&[0, 0, 0, 2, 1][..], &[0, 0, 0, 1, 2], &[0, 0, 0, 0]] {
        let mut output = Vec::new();
        assert!(serve(bytes, &mut output).is_err());
        assert_eq!(output.as_slice(), b"");
    }
}

#[test]
fn preflight_rejects_unknown_sections_before_entering_children() {
    use super::{Failure, preflight};

    let mut bytes =
        wat::parse_str(r#"(component (component (import "child" (component))))"#).unwrap();
    assert!(matches!(preflight::check(&bytes), Err(Failure::Import)));
    bytes.splice(8..8, [0x7f, 0]);
    assert!(matches!(preflight::check(&bytes), Err(Failure::Compile)));
}

#[test]
fn counts_nested_components_before_compilation() {
    let pair = "(component $pair (component $leaf) (instance (instantiate $leaf)))";
    let sixteen = "(instance (instantiate $pair))".repeat(8);
    let extra = "(component $one) (instance (instantiate $one))";
    check_expansion(&format!("{pair}{sixteen}"), extra);
}

#[test]
fn counts_repeated_core_instantiations_before_compilation() {
    let modules = "(core instance (instantiate $empty))".repeat(5);
    let group = format!("(component $group (core module $empty) {modules})");
    let fifteen = "(instance (instantiate $group))".repeat(3);
    let extra = "(core module $more) (core instance (instantiate $more))";
    check_expansion(&format!("{group}{fifteen}"), extra);
}

fn compile_with(fields: &str) -> Value {
    let source = SOURCE.replacen("(component", &format!("(component {fields}"), 1);
    exchange(&upload(&wat::parse_str(source).unwrap()))[2].clone()
}

fn check_expansion(at_limit: &str, extra: &str) {
    assert_eq!(compile_with(at_limit), json!({"ok":true}));
    let over = format!("{at_limit}{extra}");
    assert_eq!(compile_with(&over), json!({"error":"capacity"}));
}

#[test]
fn bounds_definition_depth_separately_from_instances() {
    let nested = |depth| format!("{}{}", "(component ".repeat(depth), ")".repeat(depth));
    assert_eq!(compile_with(&nested(64)), json!({"ok":true}));
    assert_eq!(compile_with(&nested(65)), json!({"error":"capacity"}));
}

#[test]
fn charges_a_definition_only_when_instantiated() {
    let many = "(instance (instantiate $leaf))".repeat(17);
    let unused = format!("(component $unused (component $leaf) {many})");
    check_expansion(&unused, "(instance (instantiate $unused))");
}

#[test]
fn refuses_indirect_component_values_even_when_local() {
    for fields in [
        r#"(component $leaf)
           (component $wrap (import "leaf" (component $arg)) (instance (instantiate $arg)))
           (instance (instantiate $wrap (with "leaf" (component $leaf))))"#,
        r#"(component $leaf) (instance $local (export "leaf" (component $leaf)))
           (alias export $local "leaf" (component $alias)) (instance (instantiate $alias))"#,
    ] {
        assert_eq!(compile_with(fields), json!({"error":"import"}));
    }
}

#[test]
fn store_counts_generated_adapters_at_open() {
    let shim = r#"(component $shim
        (core module $provider (func (export "notify")))
        (core instance $impl (instantiate $provider))
        (func (export "notify") (canon lift (core func $impl "notify"))))
      (instance $shim-instance (instantiate $shim))
      (alias export $shim-instance "notify" (func $lifted))
      (core func $notify (canon lower (func $lifted))) (core module $empty)"#;
    for (count, expected) in [
        (13, json!({"ok":true})),
        (14, json!({"error":"instantiate"})),
    ] {
        let padding = "(core instance (instantiate $empty))".repeat(count);
        let source = SOURCE.replace(
            "(core func $notify (canon lower (func $invalidate)))",
            &format!("{shim}{padding}"),
        );
        let mut requests = upload(&wat::parse_str(source).unwrap());
        requests.push(open(1, 1));
        let replies = exchange(&requests);
        assert_eq!(replies[2], json!({"ok":true}));
        assert_eq!(replies[3], expected);
    }
}

fn check_tables(at_limit: &str, over_limit: &str) {
    for (tables, expected) in [
        (at_limit, json!({"ok":true})),
        (over_limit, json!({"error":"instantiate"})),
    ] {
        let source = SOURCE.replace("(global $next", &format!("{tables} (global $next"));
        let mut requests = upload(&wat::parse_str(source).unwrap());
        requests.push(open(1, 1));
        assert_eq!(exchange(&requests)[3], expected);
    }
}

#[test]
fn caps_table_count() {
    let table = "(table 1 funcref)";
    check_tables(&table.repeat(4), &table.repeat(5));
}

#[test]
fn caps_table_elements() {
    check_tables("(table 10000 funcref)", "(table 10001 funcref)");
}

fn check_oversized_reply(length: u32, error: &str, invalidated: bool) {
    let notify = if invalidated { "call $invalidate" } else { "" };
    let source = SOURCE.replace("i32.const 0)", &format!("{notify} i32.const 0)"));
    let mut requests = upload(&wat::parse_str(source).unwrap());
    requests.extend([open(1, 1), event(length), call(1, 1), open(1, 1)]);
    let replies = exchange(&requests);
    assert_eq!(
        replies[5],
        json!({"error":error,"message":"the call may have run","invalidated":invalidated})
    );
    let reopen = if error == "trap" {
        json!({"ok":true})
    } else {
        json!({"error":"scope"})
    };
    assert_eq!(replies[6], reopen);
}

#[test]
fn reports_escaped_reply_overflow() {
    for invalidated in [false, true] {
        check_oversized_reply(200_000, "output", invalidated);
    }
}

#[test]
fn reports_lift_overflow() {
    for invalidated in [false, true] {
        check_oversized_reply(300_000, "trap", invalidated);
    }
}
