use std::io::{Seek as _, Write as _};

use fleet_protocol::{Manifest, RequestBody, extension::MAX_FRAME};
use serde_json::{Value, json};

use super::{Fleet, run_scripted_cli, run_with_contract_daemon, run_with_scripted_daemon};

const WARNING: &str = "Extension data is temporary. A store can reopen empty.";
const INVALID: &str = "Supply a tool and a JSON object or -.";
const UNAVAILABLE: &str = "Extension unavailable. The tool did not run.";
const UNKNOWN: &str = "The tool may have run. Do not repeat the call.";
const CALL: &[&str] = &["run", "ext", "probe", "help", "{}"];

fn request(action: &Value) -> RequestBody {
    serde_json::from_value(json!({"method":"run_extension","params":{"action":action}})).unwrap()
}

fn call() -> RequestBody {
    request(&json!({"kind":"call","extension":"probe","tool":"help","arguments":{}}))
}

fn reply(data: &Value) -> Value {
    json!({"ok":{"type":"extension_outcome","data":data}})
}

#[test]
fn usage_is_private_and_never_starts_a_daemon() {
    let fleet = Fleet::new();
    let help = fleet.ok(&["run", "ext", "--help"]);
    assert!(!help.contains(WARNING));
    for tail in [
        &["probe", "private"][..],
        &["probe", "help", "private"],
        &["probe", "help", "--private"],
        &["probe", "help", "[]"],
        &["probe", "help", "null"],
        &["probe", "help", "{}", "private"],
        &["--session", "private"],
    ] {
        let output = fleet.output(&[&["run", "ext"], tail].concat());
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(output.stdout, b"");
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            error.contains(INVALID) && !error.contains("private"),
            "{error}"
        );
    }
    let offline = fleet.output(CALL);
    assert_eq!(offline.status.code(), Some(3));
    assert_eq!(offline.stderr, format!("{UNAVAILABLE}\n").as_bytes());
    assert!(fleet.daemon_pid().is_none());
}

#[test]
fn syntax_errors_do_not_depend_on_the_program_name_or_usage_text() {
    use std::os::unix::{ffi::OsStrExt as _, process::CommandExt as _};

    let fleet = Fleet::new();
    for json in [false, true] {
        for invalid in [b"--private".as_slice(), b"private\xff"] {
            let mut cmd = fleet.cmd(&["--home", "run", "run", "--no-start", "ext"]);
            cmd.arg0("renamed");
            if json {
                cmd.arg("--json");
            }
            let output = cmd
                .arg(std::ffi::OsStr::from_bytes(invalid))
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(2));
            assert_eq!(output.stdout, b"");
            if json {
                assert_eq!(
                    serde_json::from_slice::<Value>(&output.stderr).unwrap(),
                    json!({"code":2,"message":INVALID})
                );
            } else {
                assert_eq!(output.stderr, format!("{INVALID}\n").as_bytes());
            }
        }
    }
}

#[test]
fn stdin_consumes_at_most_one_probe_byte() {
    let fleet = Fleet::new();
    let mut file = std::fs::File::create_new(fleet.home.path().join("input")).unwrap();
    file.write_all(b"{}").unwrap();
    file.write_all(&vec![b' '; MAX_FRAME - 2]).unwrap();
    for (size, code) in [(MAX_FRAME, 3), (MAX_FRAME + 8192, 2)] {
        file.set_len(size as u64).unwrap();
        file.rewind().unwrap();
        let output = fleet
            .cmd(&["run", "ext", "probe", "read", "-"])
            .stdin(file.try_clone().unwrap())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code));
        assert_eq!(
            file.stream_position().unwrap(),
            size.min(MAX_FRAME + 1) as u64
        );
    }
}

#[tokio::test]
async fn missing_method_never_sends_a_request() {
    let mut disabled = Manifest::current();
    disabled.methods.retain(|name| name != "run_extension");
    for manifest in [Manifest::default(), disabled] {
        let output = run_with_contract_daemon(CALL, manifest, [], async |mut cmd| {
            cmd.output().await.unwrap()
        })
        .await;
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stdout, b"");
        assert_eq!(output.stderr, format!("{UNAVAILABLE}\n").as_bytes());
    }
}

#[tokio::test]
async fn discovery_and_results_have_no_wire_tag_or_terminal_controls() {
    let tools =
        json!([{"name":"help","description":"read\u{1b}","input_schema":{"type":"object"}}]);
    for (args, expected, data, code, plain) in [
        (
            &["run", "ext"][..],
            request(&json!({"kind":"list"})),
            json!({"kind":"extensions","extensions":[]}),
            0,
            "",
        ),
        (
            &["run", "ext"],
            request(&json!({"kind":"list"})),
            json!({"kind":"extensions","extensions":["probe"]}),
            0,
            "probe\n",
        ),
        (
            &["run", "ext", "probe"],
            request(&json!({"kind":"tools","extension":"probe"})),
            json!({"kind":"tools","tools":tools}),
            0,
            "help read? {\"type\":\"object\"}\n",
        ),
        (
            CALL,
            call(),
            json!({"kind":"result","text":"0","is_error":false}),
            0,
            "0\n",
        ),
        (
            CALL,
            call(),
            json!({"kind":"result","text":"bad\u{1b}\u{9b}","is_error":true}),
            1,
            "bad??\n",
        ),
    ] {
        let mut data = data;
        data["temporary"] = json!(true);
        let response = reply(&data);
        data.as_object_mut().unwrap().remove("kind");
        let human = run_scripted_cli(args, [(expected.clone(), response.clone())]).await;
        assert_eq!(human.status.code(), Some(code));
        assert_eq!(human.stdout, plain.as_bytes());
        let output = run_scripted_cli(&[args, &["--json"]].concat(), [(expected, response)]).await;
        assert_eq!(output.status.code(), Some(code));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            data
        );
        assert!(
            !String::from_utf8(output.stdout)
                .unwrap()
                .contains(['\u{1b}', '\u{9b}'])
        );
        if data.get("extensions").is_some() {
            assert!(human.stderr.is_empty() && output.stderr.is_empty());
            continue;
        }
        assert_eq!(human.stderr, format!("{WARNING}\n").as_bytes());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr).unwrap()["message"],
            WARNING
        );
    }
}

#[tokio::test]
async fn person_can_call_help_with_escaped_stdin() {
    let session = fleet_core::SessionId::new();
    let args = [
        "run",
        "ext",
        "--session",
        &session.to_string(),
        "probe",
        "help",
        "-",
    ];
    let expected =
        serde_json::from_value(json!({"method":"run_extension","params":{"session":session,
        "action":{"kind":"call","extension":"probe","tool":"help","arguments":{"key":"\n\""}}}}))
        .unwrap();
    let response = reply(&json!({"kind":"result","text":"0","is_error":false,"temporary":true}));
    let output = run_with_contract_daemon(
        &args,
        Manifest::current(),
        [(expected, response)],
        async |mut cmd| {
            use tokio::io::AsyncWriteExt as _;
            let mut child = cmd
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(br#"{"key":"\n\""}"#)
                .await
                .unwrap();
            child.wait_with_output().await.unwrap()
        },
    )
    .await;
    assert!(output.status.success());
    assert_eq!(output.stdout, b"0\n");
    assert_eq!(output.stderr, format!("{WARNING}\n").as_bytes());
}

#[tokio::test]
async fn empty_checklist_does_not_warn_about_temporary_data() {
    let ids = json!({"kind":"extensions","extensions":["checklist"],"temporary":false});
    let tools = json!({"kind":"tools","tools":[],"temporary":false});
    let discover = json!({"kind":"tools","extension":"checklist"});
    for (args, action, data) in [
        (&["run", "ext"][..], json!({"kind":"list"}), ids),
        (&["run", "ext", "checklist"], discover, tools),
    ] {
        let output = run_scripted_cli(args, [(request(&action), reply(&data))]).await;
        assert!(output.status.success() && output.stderr.is_empty());
    }
    let action = json!({"kind":"call","extension":"checklist","tool":"list","arguments":{}});
    let empty = r#"{"open":[],"done":[]}"#;
    let answer = json!({"kind":"result","text":empty,"is_error":false,"temporary":false});
    let output = run_scripted_cli(
        &["--json", "run", "ext", "checklist", "list", "{}"],
        [(request(&action), reply(&answer))],
    )
    .await;
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["temporary"],
        false
    );
    assert_eq!(output.stderr, b"");
}

#[tokio::test]
async fn outside_input_refusal_explains_how_to_start_over() {
    let message = "Fleet refuses extension calls in chats marked as having outside input. Ask the person to start a new chat in the Fleet app.";
    for json in [false, true] {
        let args = if json {
            &[&["--json"], CALL].concat()[..]
        } else {
            CALL
        };
        let answer = json!({"kind":"refused","outside_input":true});
        let output = run_scripted_cli(args, [(call(), reply(&answer))]).await;
        assert_eq!(output.status.code(), Some(4));
        assert_eq!(output.stdout, b"");
        if json {
            let stderr = String::from_utf8(output.stderr).unwrap();
            let lines: Vec<Value> = stderr
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(lines, [json!({"code":4,"message":message})]);
        } else {
            assert_eq!(output.stderr, format!("{message}\n").as_bytes());
        }
    }
}

#[tokio::test]
async fn typed_failures_have_fixed_diagnostics() {
    for (kind, code, message) in [
        ("invalid_input", 2, INVALID),
        ("unavailable", 3, UNAVAILABLE),
        ("busy", 3, "Busy, try again."),
        (
            "session_busy",
            3,
            "Busy, try again. This session has two waiting calls.",
        ),
        (
            "earlier_worker",
            3,
            "An earlier worker may still be running.",
        ),
        ("start_failed", 3, "The extension worker could not start."),
        (
            "component_refused",
            3,
            "The extension worker refused the component.",
        ),
        ("refused", 4, "Extension tool call refused."),
        ("missing_session", 4, "A person must specify --session."),
        ("session_override", 4, "An agent cannot specify --session."),
        ("unknown", 5, UNKNOWN),
        (
            "state_unreadable",
            3,
            "Fleet cannot read the saved list. The tool did not run.",
        ),
        (
            "state_not_saved",
            1,
            "Fleet did not save the change. Try again.",
        ),
        (
            "state_too_large",
            1,
            "The list exceeds 1 MiB or a part exceeds 128 KiB. Fleet kept the previous list. Shorten the edit and try again.",
        ),
        (
            "not_released",
            5,
            "The call may have run. The answer was not released. Do not repeat the call.",
        ),
        (
            "reply_busy",
            5,
            "The call may have run. The answer could not be checked. Do not repeat the call.",
        ),
    ] {
        let output = run_scripted_cli(
            &[&["--json"], CALL].concat(),
            [(call(), reply(&json!({"kind":kind})))],
        )
        .await;
        assert_eq!(output.status.code(), Some(code));
        assert_eq!(output.stdout, b"");
        let stderr = String::from_utf8(output.stderr).unwrap();
        let lines: Vec<Value> = stderr
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines, [json!({"code":code,"message":message})]);
        if matches!(kind, "refused" | "session_override") {
            for name in ["probe", "absent"] {
                let action = json!({"kind":"call","extension":name,"tool":"read","arguments":{}});
                let output = run_scripted_cli(
                    &["run", "ext", name, "read", "{}"],
                    [(request(&action), reply(&json!({"kind":kind})))],
                )
                .await;
                assert_eq!(output.status.code(), Some(4));
                assert_eq!(output.stdout, b"");
                assert_eq!(output.stderr, format!("{message}\n").as_bytes());
            }
        }
    }
}

#[tokio::test]
async fn failed_stdout_preserves_the_tool_status() {
    use std::os::{fd::OwnedFd, unix::net::UnixDatagram};

    for (args, is_error) in [(CALL.to_vec(), true), ([&["--json"], CALL].concat(), false)] {
        let response =
            reply(&json!({"kind":"result","text":"private","is_error":is_error,"temporary":true}));
        let output = run_with_contract_daemon(
            &args,
            Manifest::current(),
            [(call(), response)],
            async |mut cmd| {
                if is_error {
                    let (reader, writer) = std::io::pipe().unwrap();
                    drop(reader);
                    cmd.stdout(writer);
                } else {
                    cmd.stdout(OwnedFd::from(UnixDatagram::unbound().unwrap()));
                }
                cmd.spawn().unwrap().wait_with_output().await.unwrap()
            },
        )
        .await;
        let message = "Cannot write extension output. Do not repeat the call.";
        assert_eq!(output.status.code(), Some(i32::from(is_error)));
        if is_error {
            assert_eq!(output.stderr, format!("{WARNING}\n{message}\n").as_bytes());
        } else {
            let stderr = String::from_utf8(output.stderr).unwrap();
            let lines: Vec<Value> = stderr
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(
                lines,
                [
                    json!({"code":0,"message":WARNING}),
                    json!({"code":0,"message":message})
                ]
            );
        }
    }
}

#[tokio::test]
async fn a_lost_answer_never_replays_the_call() {
    for (args, code, message) in [(&["run", "ext"][..], 3, UNAVAILABLE), (CALL, 5, UNKNOWN)] {
        let output = run_with_scripted_daemon(
            args,
            Manifest::current(),
            async |mut cmd| cmd.output().await.unwrap(),
            async |mut peer, _| {
                use fleet_protocol::ClientMessage;
                use futures::StreamExt as _;
                use tokio::io::AsyncWriteExt as _;

                let ClientMessage::Request(frame) = peer.next().await.unwrap().unwrap().unwrap()
                else {
                    panic!("expected one request");
                };
                let expected = if code == 5 {
                    call()
                } else {
                    request(&json!({"kind":"list"}))
                };
                assert_eq!(frame.body, expected);
                peer.get_mut().shutdown().await.unwrap();
                assert!(matches!(
                    peer.next().await,
                    None | Some(Ok(Ok(ClientMessage::Goodbye)))
                ));
            },
        )
        .await;
        assert_eq!(output.status.code(), Some(code));
        assert_eq!(output.stderr, format!("{message}\n").as_bytes());
        assert_eq!(output.stdout, b"");
    }
}
