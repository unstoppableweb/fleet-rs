use super::*;
use tokio::io::{DuplexStream, duplex};
use tokio_util::codec::Framed;

#[test]
fn stops_override_cleanup_failure_which_overrides_success() {
    let shutdown = CancellationToken::new();
    let cancel = CancellationToken::new();
    let failure = |deadline| {
        let stop = check_call(&shutdown, &shutdown, &cancel, Instant::now() >= deadline);
        let cleanup = Err(fleet_proc::ProcError::ShuttingDown);
        finish_call(stop, cleanup, Ok(json!({"content":[]}))).unwrap_err()
    };
    let now = Instant::now();
    let error = failure(now + DEADLINE);
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
    assert_eq!(error.message, MANAGED_STDIO_UNAVAILABLE);
    assert_eq!(failure(now).code, fleet_protocol::ErrorCode::Timeout);
    cancel.cancel();
    assert_eq!(failure(now).message, "managed MCP call cancelled");
    shutdown.cancel();
    assert_eq!(failure(now).message, "daemon is shutting down");
}

#[cfg(unix)]
mod one_shot {
    use super::*;
    use fleet_protocol::ErrorCode;
    use tokio::time::{Instant, sleep};

    const SERVER: &str = r"
import fcntl, json, os, signal, sys, time
case = sys.argv[1]
marker = os.environ['MARKER']
assert 'PATH' not in os.environ
assert os.path.samestat(os.fstat(2), os.stat(os.devnull))
print(marker, file=sys.stderr, flush=True)
lock = open('group', 'w')
fcntl.flock(lock, fcntl.LOCK_EX)
if not os.fork():
    time.sleep(30)
    sys.exit()
def receive(method):
    frame = json.loads(input())
    assert frame['jsonrpc'] == '2.0' and frame['method'] == method
    if case == method:
        open('ready', 'w').close()
        time.sleep(30)
    return frame
init = receive('initialize')
assert init['params']['clientInfo']['name'] and init['params']['capabilities'] == {}
version = init['params']['protocolVersion']
if case.startswith('2025-'): version = case
if case == 'bad-init': version = marker
info = dict(protocolVersion=version, capabilities={'tools':{}}, serverInfo=dict(name='local', version='1'))
if case == 'missing': del info['serverInfo']
if case == 'tools': del info['capabilities']['tools']
if case == 'name': del info['serverInfo']['name']
if case == 'version': del info['serverInfo']['version']
print(json.dumps(dict(jsonrpc='2.0', id=init['id'], result=info)), flush=True)
assert 'id' not in receive('notifications/initialized')
call = receive('tools/call')
assert case == 'outgoing' or call['params'] == dict(name='read', arguments=dict(count=3))
reply = dict(jsonrpc='2.0', id=call['id'], result=dict(content=[]))
if case.startswith('{'): reply['result'] = json.loads(case)
if case == 'method': print(json.dumps(dict(reply, method='ping')), flush=True)
if case == 'non-string': print(json.dumps(dict(reply, method=1)), flush=True)
if case == 'method-error': print(json.dumps(dict(jsonrpc='2.0', id=call['id'], method='ping', error={})), flush=True)
if case == 'flag': reply['result']['isError'] = marker
if case == 'object': reply['result']['structuredContent'] = marker
if case == 'content': reply['result']['content'] = marker
def wait_for_stop(*_):
    open('ready', 'w').close()
    while not os.path.exists('stopped'): time.sleep(0.005)
    sys.exit()
if case == 'reap': signal.signal(signal.SIGTERM, wait_for_stop)
def terminated(*_):
    open('term', 'w').close()
    if case != 'ignore-eof': sys.exit()
if case in ('eof', 'ignore-eof'): signal.signal(signal.SIGTERM, terminated)
if case == 'exit': sys.exit()
if case == 'wrong': reply['id'] = init['id']
if case == 'invalid': reply['jsonrpc'] = marker
if case == 'both': reply['error'] = dict(code=-1, message=marker)
if case == 'error': reply = dict(jsonrpc='2.0', id=call['id'], error=dict(code=-1, message=marker))
if case == 'huge': reply['result']['text'] = marker * 80000
if case == 'array': reply = [reply]
print(marker if case == 'garbage' else json.dumps(reply), flush=True)
if case not in ('reap', 'ignore-eof'):
    assert sys.stdin.read() == ''
    if case == 'eof':
        time.sleep(0.05)
        try:
            print(json.dumps(dict(jsonrpc='2.0', method='notifications/final', params='x' * 262144)), flush=True)
        except BrokenPipeError:
            open('broken', 'w').close()
            sys.exit()
        open('clean', 'w').close()
    sys.exit()
time.sleep(30)
";

    async fn run(case: &str, stop: Option<&str>) -> ServiceResult<Value> {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let supervisor = Supervisor::new();
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let marker = "private-marker";
        let mut arguments = serde_json::Map::new();
        arguments.insert("count".into(), json!(3));
        if case == "outgoing" {
            let text = "a".repeat(MAX_MANAGED_MCP_LINE);
            arguments.insert("text".into(), Value::String(text));
        }
        let call = StdioCall {
            transport: McpTransport::Stdio {
                command: "/usr/bin/python3".into(),
                args: vec!["-c".into(), SERVER.into(), case.into()],
                env: vec![("MARKER".into(), marker.into())],
            },
            line: call_line("read", arguments),
            deadline: Instant::now() + DEADLINE,
            cancel: cancel.clone(),
            shutdown: shutdown.clone(),
            server_stop: CancellationToken::new(),
        };
        let excluded = ["PATH".into(), "MARKER".into()];
        let mut result = std::pin::pin!(call_stdio(
            &supervisor,
            dir.path(),
            &excluded,
            call,
            Dispatch::Fixture
        ));
        if let Some(stop) = stop {
            tokio::select! {
                biased;
                () = async {
                    while !dir.path().join("ready").exists() {
                        sleep(Duration::from_millis(5)).await;
                    }
                } => {},
                _ = &mut result => panic!("{case} ended before {stop}"),
            }
            if stop.contains("deadline") {
                tokio::time::pause();
                tokio::time::advance(DEADLINE).await;
                tokio::time::resume();
            }
            if stop.contains("cancel") {
                cancel.cancel();
            }
            if stop.contains("shutdown") {
                shutdown.cancel();
            }
            if case == "reap" {
                std::fs::write(dir.path().join("stopped"), []).unwrap();
            }
        }
        let result = timeout(Duration::from_secs(10), result).await.unwrap();
        assert_eq!(supervisor.spawned_total(), 1, "{case}");
        assert_eq!(supervisor.live_count(), 0, "{case}");
        if case == "eof" {
            assert!(!dir.path().join("broken").exists());
            assert!(!dir.path().join("term").exists());
            assert!(dir.path().join("clean").exists());
        } else if case == "ignore-eof" {
            assert!(dir.path().join("term").exists());
        }
        let lock = std::fs::File::open(dir.path().join("group")).unwrap();
        timeout(Duration::from_secs(3), async {
            while lock.try_lock().is_err() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        if let Err(error) = &result {
            assert!(!format!("{error} {error:?}").contains(marker));
        }
        result
    }

    #[tokio::test]
    async fn graceful_eof_and_escalation() {
        for case in ["eof", "ignore-eof"] {
            assert_eq!(run(case, None).await.unwrap(), json!({"content":[]}));
        }
    }

    #[tokio::test]
    async fn handshake_calls_once_and_reaps_the_group() {
        let result = json!({"isError":false, "structuredContent":{"count":3}, "content":[
            {"type":"text","text":"done"},
            {"type":"image","data":"YQ==","mimeType":"image/png"},
            {"type":"audio","data":"YQ==","mimeType":"audio/wav"},
            {"type":"resource_link","uri":"test:data","name":"data"},
            {"type":"resource","resource":{"uri":"test:data","text":"done"}},
            {"type":"resource","resource":{"uri":"test:data","blob":"YQ=="}}
        ]});
        assert_eq!(run(&result.to_string(), None).await.unwrap(), result);
        for version in ["2025-03-26", "2025-06-18", "2025-11-25"] {
            assert_eq!(run(version, None).await.unwrap(), json!({"content":[]}));
        }
    }

    #[tokio::test]
    async fn rejects_bad_replies_and_large_frames_without_disclosing_values() {
        for case in [
            "missing",
            "tools",
            "name",
            "version",
            "method",
            "non-string",
            "method-error",
            "flag",
            "object",
            "content",
            "bad-init",
            "wrong",
            "invalid",
            "garbage",
            "both",
            "error",
            "exit",
            "huge",
            "array",
            "outgoing",
        ] {
            let error = run(case, None).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable, "{case}");
        }
        for block in [
            json!({"type":"text"}),
            json!({"type":"image","data":"YQ=="}),
            json!({"type":"image","mimeType":"image/png"}),
            json!({"type":"audio","data":"YQ=="}),
            json!({"type":"audio","mimeType":"audio/wav"}),
            json!({"type":"resource_link","uri":"test:data"}),
            json!({"type":"resource_link","name":"data"}),
            json!({"type":"resource","resource":{"text":"done"}}),
            json!({"type":"resource","resource":{"blob":"YQ=="}}),
            json!({"type":"resource","resource":{"uri":"test:data"}}),
            json!({"type":"unknown"}),
        ] {
            let case = json!({"content":[block]}).to_string();
            let error = run(&case, None).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable, "{case}");
        }
    }

    #[tokio::test]
    async fn stop_priority_during_requests_and_cleanup() {
        let shutdown = "daemon is shutting down";
        let cancel = "managed MCP call cancelled";
        let error = run("reap", Some("shutdown")).await.unwrap_err();
        assert_eq!(error.message, shutdown);
        for case in ["initialize", "tools/call"] {
            let error = run(case, Some("deadline")).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Timeout);
            for (stop, expected) in [
                ("shutdown", shutdown),
                ("cancel", cancel),
                ("cancel+deadline", cancel),
                ("shutdown+cancel+deadline", shutdown),
            ] {
                let error = run(case, Some(stop)).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::Unavailable);
                assert_eq!(error.message, expected);
            }
        }
    }
}

async fn read(peer: &mut Framed<DuplexStream, LinesCodec>) -> Value {
    serde_json::from_str(&peer.next().await.unwrap().unwrap()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn call_with_server_notifications() {
    exchange_call("2025-11-25", false, false).await;
}

#[tokio::test(start_paused = true)]
async fn call_with_server_requests() {
    exchange_call("2025-06-18", true, false).await;
}

#[tokio::test(start_paused = true)]
async fn call_with_march_messages() {
    exchange_call("2025-03-26", false, false).await;
}

#[tokio::test(start_paused = true)]
async fn call_result_ends_blocked_replies() {
    exchange_call("2025-11-25", true, true).await;
    exchange_call("2025-03-26", false, true).await;
}

#[tokio::test(start_paused = true)]
async fn call_result_survives_a_closed_reply_pipe() {
    let (relay, peer) = duplex(512);
    let (stdout, mut stdin) = tokio::io::split(relay);
    let mut stdout = FramedRead::new(stdout, LinesCodec::new());
    let child = async move {
        let mut peer = Framed::new(peer, LinesCodec::new());
        let call = read(&mut peer).await;
        assert_eq!(call["method"], "tools/call");
        let ping = json!({"jsonrpc":"2.0","id":7,"method":"ping"});
        let result = json!({"jsonrpc":"2.0","id":call["id"],"result":{"content":[]}});
        peer.send(format!("{ping}\n{result}")).await.unwrap();
    };
    let mut inbox = CallInbox::default();
    let call = inbox.request(
        &mut stdout,
        &mut stdin,
        Some(Dispatch::Fixture),
        Some(CALL_ID),
        call_line("read", serde_json::Map::new()),
    );
    let (result, ()) = tokio::join!(call, child);
    assert_eq!(result.unwrap(), json!({"content":[]}));
}

async fn exchange_call(version: &str, large_reply: bool, blocked: bool) {
    use tokio::io::AsyncReadExt as _;

    let batches = version == "2025-03-26";
    let (relay, peer) = duplex(512);
    let mut pipe = tokio::io::split(relay);
    let mut peer = Framed::new(peer, LinesCodec::new());
    let child = async {
        let init = read(&mut peer).await;
        let response = json!({"jsonrpc":"2.0","id":init["id"],"result":{
            "protocolVersion":version, "capabilities":{"tools":{}},
            "serverInfo":{"name":"fixture","version":"1"}
        }});
        peer.send(response.to_string()).await.unwrap();
        assert_eq!(read(&mut peer).await["method"], "notifications/initialized");
        if peer.read_buffer().is_empty() {
            let first = peer.get_mut().read_u8().await.unwrap();
            peer.read_buffer_mut().extend_from_slice(&[first]);
        }
        let id = if large_reply {
            json!("x".repeat(8192))
        } else {
            json!(7)
        };
        let ping = json!({"jsonrpc":"2.0","id":id,"method":"ping"});
        let notice = json!({"jsonrpc":"2.0","method":"notifications/message",
            "params":{"level":"info","data":"a".repeat(65_536)}});
        if batches {
            peer.send(json!([notice]).to_string()).await.unwrap();
            let unknown = json!({"jsonrpc":"2.0","id":8,"method":"other"});
            peer.send(json!([ping, notice, unknown]).to_string())
                .await
                .unwrap();
        } else {
            peer.send(ping.to_string()).await.unwrap();
        }
        peer.send(notice.to_string()).await.unwrap();
        let call = read(&mut peer).await;
        assert_eq!(call["method"], "tools/call");
        let result = json!({"jsonrpc":"2.0","id":call["id"],"result":{"content":[]}});
        if blocked {
            let ping = json!({"jsonrpc":"2.0","id":"x".repeat(8192),"method":"ping"});
            let line = if batches {
                json!([ping, result]).to_string()
            } else {
                result.to_string()
            };
            peer.send(line).await.unwrap();
            return;
        }
        if large_reply {
            peer.send(notice.to_string()).await.unwrap();
            let next = json!({"jsonrpc":"2.0","id":9,"method":"ping"});
            peer.send(next.to_string()).await.unwrap();
        }
        let reply = read(&mut peer).await;
        if batches {
            assert_eq!(
                reply,
                json!([
                    {"jsonrpc":"2.0","id":7,"result":{}},
                    {"jsonrpc":"2.0","id":8,"error":{"code":-32601,"message":"Method not found"}}
                ])
            );
            peer.send(json!([ping]).to_string()).await.unwrap();
            assert_eq!(
                read(&mut peer).await,
                json!([{"jsonrpc":"2.0","id":7,"result":{}}])
            );
        } else {
            assert_eq!(reply["id"], id);
        }
        if large_reply {
            assert_eq!(read(&mut peer).await["id"], 9);
        }
        peer.send(result.to_string()).await.unwrap();
    };
    let arguments = serde_json::Map::from_iter([("text".into(), json!("b".repeat(65_536)))]);
    let session = async {
        let client = exchange(&mut pipe, Dispatch::Fixture, call_line("read", arguments));
        let (result, ()) = tokio::join!(async { client.await.unwrap() }, child);
        assert_eq!(result, json!({"content":[]}));
    };
    timeout(Duration::from_secs(2), session).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn managed_stdio_deadline_and_cancellation_keep_the_pipe_open() {
    for case in ["deadline", "cancel", "full"] {
        let (relay, peer) = duplex(4096);
        let mut peer = Framed::new(peer, LinesCodec::new());
        let (sender, requests) = mpsc::channel(LIMIT + 1);
        tokio::spawn(async move {
            let mut relay = tokio::io::split(relay);
            run_stdio(&mut relay, requests, |_| {}).await;
        });
        let issue = |message| {
            let (reply, result) = oneshot::channel();
            let cancel = CancellationToken::new();
            let request = ManagedMcpRequest {
                message,
                reply,
                cancel: cancel.clone(),
            };
            assert!(sender.try_send(request).is_ok());
            (cancel, result)
        };
        let call = |id| json!({"jsonrpc":"2.0","method":"ping","id":id});
        let mut old = Value::Null;
        for _ in 0..if case == "cancel" { LIMIT + 1 } else { 1 } {
            let (token, mut answer) = issue(call(0));
            old = read(&mut peer).await["id"].take();
            if case == "full" {
                for id in 1..LIMIT {
                    let _ = issue(call(id));
                    read(&mut peer).await;
                }
                for id in [0, LIMIT] {
                    let rejected = issue(call(id)).1.await.unwrap();
                    assert_eq!(rejected["error"]["message"], MANAGED_STDIO_UNAVAILABLE);
                }
                let (_, ack) = issue(
                    json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0}}),
                );
                assert_eq!(ack.await.unwrap(), json!({"jsonrpc":"2.0","result":{}}));
            } else if case == "cancel" {
                token.cancel();
            }
            assert_eq!(read(&mut peer).await["params"]["requestId"], old);
            let error = answer.try_recv().unwrap();
            assert_eq!(error["id"], 0);
            assert_eq!(error["error"]["message"], MANAGED_STDIO_UNAVAILABLE);
        }
        let (_, answer) = issue(call(0));
        let fresh = read(&mut peer).await["id"].take();
        for (id, result) in [(old, "late"), (fresh, "fresh")] {
            let response = json!({"jsonrpc":"2.0","id":id,"result":result});
            peer.send(response.to_string()).await.unwrap();
        }
        let expected = json!({"jsonrpc":"2.0","id":0,"result":"fresh"});
        assert_eq!(answer.await.unwrap(), expected);
    }
}
