use super::*;
use tokio::io::{DuplexStream, duplex};

#[tokio::test]
async fn managed_stdio_accepts_late_exit_proof() {
    let supervisor = Supervisor::new();
    let child = supervisor
        .spawn(SpawnSpec::new("sleep").args(["30"]))
        .unwrap();
    let cancel = CancellationToken::new();
    let mut admission = StdioAdmission::with_test_reap(cancel, tokio::spawn(async { false }));
    admission.servers[0].identity =
        Some(OrphanRecord::for_pid(child.pid(), child.pgid(), "fixture"));
    let removed = ["test".into()];
    let before_exit = admission.reap_removed(&removed, false).await;
    child.shutdown(ShutdownLadder::default()).await.unwrap();
    assert!(!before_exit);
    assert!(admission.reap_removed(&removed, false).await);
}

async fn read(peer: &mut Framed<DuplexStream, LinesCodec>) -> Value {
    serde_json::from_str(&peer.next().await.unwrap().unwrap()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn managed_stdio_deadline_and_cancellation_keep_the_pipe_open() {
    for case in ["deadline", "cancel", "full"] {
        let (relay, peer) = duplex(4096);
        let mut peer = Framed::new(peer, LinesCodec::new());
        let (sender, requests) = mpsc::channel(LIMIT + 1);
        tokio::spawn(async move {
            let mut relay = Framed::new(relay, LinesCodec::new());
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
