//! Connection tests over `tokio::io::duplex` with a scripted fake server.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf, split};

use super::*;
use crate::protocol::requests::{ThreadStartParams, TurnInterruptParams};
use fleet_harness::HarnessError;

/// How the fake server treats the `skills/list` every session asks for right
/// after it opens (a request no test of another feature wants to see).
pub(crate) enum SkillsScript {
    /// Answer it with this result without telling the test, and keep reading.
    Auto(Value),
    /// Hand it to the test like any other frame.
    Manual,
}

/// The `skills/list` result of a directory with no skills.
pub(crate) fn no_skills() -> Value {
    json!({"data": [{"cwd": "/work/tree", "errors": [], "skills": []}]})
}

/// The server end of the pipe.
pub(crate) struct Server {
    read: LineReader<ReadHalf<DuplexStream>>,
    write: WriteHalf<DuplexStream>,
    skills: SkillsScript,
    auto_config: bool,
    pub(crate) user_agent: &'static str,
    /// The params of every `skills/list` seen, answered or not.
    pub(crate) skills_asked: Vec<Value>,
}

impl Server {
    pub(crate) fn new(
        read: LineReader<ReadHalf<DuplexStream>>,
        write: WriteHalf<DuplexStream>,
    ) -> Self {
        Self {
            read,
            write,
            skills: SkillsScript::Auto(no_skills()),
            auto_config: false,
            user_agent: "fake/0.0.0",
            skills_asked: Vec::new(),
        }
    }

    /// Hands `skills/list` requests to the test from now on.
    pub(crate) fn manual_skills(&mut self) {
        self.skills = SkillsScript::Manual;
    }

    /// Answers routine config reads while session tests expect another RPC.
    pub(crate) fn auto_config(&mut self) {
        self.auto_config = true;
    }

    /// Next expected frame. Config reads are answered only with opt-in.
    pub(crate) async fn expect(&mut self, method: &str) -> Value {
        let mut frame = self.recv().await;
        while self.auto_config && method != "config/read" && frame["method"] == "config/read" {
            self.reply(&frame, json!({"config": {}})).await;
            frame = self.recv().await;
        }
        assert_eq!(frame["method"], method, "unexpected frame: {frame}");
        frame
    }

    /// Answers a client request with `result`.
    pub(crate) async fn reply(&mut self, request: &Value, result: Value) {
        self.send(json!({"id": request["id"], "result": result}))
            .await;
    }

    /// Next raw framing event (for drain loops).
    pub(crate) async fn next_line(&mut self) -> std::io::Result<Next<'_>> {
        self.read.next().await
    }

    /// Next client frame as JSON after answering scripted skills requests.
    pub(crate) async fn recv(&mut self) -> Value {
        loop {
            let frame = self.recv_raw().await;
            if frame["method"] == "skills/list" {
                self.skills_asked.push(frame["params"].clone());
                if let SkillsScript::Auto(result) = &self.skills {
                    let reply = json!({"id": frame["id"], "result": result});
                    self.send(reply).await;
                    continue;
                }
            }
            return frame;
        }
    }

    async fn recv_raw(&mut self) -> Value {
        match tokio::time::timeout(Duration::from_secs(10), self.read.next())
            .await
            .expect("mock server timed out waiting for a client frame")
            .unwrap()
        {
            Next::Line(l) => serde_json::from_slice(l).unwrap(),
            other => panic!("unexpected framing event {other:?}"),
        }
    }

    pub(crate) async fn send(&mut self, v: Value) {
        let mut line = serde_json::to_vec(&v).unwrap();
        line.push(b'\n');
        self.write.write_all(&line).await.unwrap();
    }

    pub(crate) async fn send_raw(&mut self, bytes: &[u8]) {
        self.write.write_all(bytes).await.unwrap();
    }

    pub(crate) async fn close_stdout(&mut self) {
        self.write.shutdown().await.unwrap();
    }

    /// Answers `initialize` and consumes `initialized`.
    pub(crate) async fn handshake(&mut self) {
        self.handshake_with_home(Some("/h")).await;
    }

    pub(crate) async fn handshake_with_home(&mut self, home: Option<&str>) {
        let init = self.recv().await;
        assert_eq!(init["method"], "initialize");
        assert!(init.get("jsonrpc").is_none());
        assert_eq!(init["params"]["capabilities"]["experimentalApi"], true);
        let mut result = json!({"userAgent": self.user_agent});
        if let Some(home) = home {
            result["codexHome"] = json!(home);
        }
        self.send(json!({"id": init["id"], "result": result})).await;
        let initialized = self.recv().await;
        assert_eq!(initialized, json!({"method": "initialized"}));
    }

    /// Answers a `thread/start` with `thread_id` and returns the params.
    pub(crate) async fn answer_thread_start(&mut self, thread_id: &str) -> Value {
        let req = self.expect("thread/start").await;
        self.send(json!({"id": req["id"], "result": {"thread": {"id": thread_id}}}))
            .await;
        req["params"].clone()
    }
}

pub(crate) fn fast_config() -> ConnectionConfig {
    ConnectionConfig {
        request_timeout: Duration::from_secs(5),
        initialize_timeout: Duration::from_secs(5),
        stall_timeout: Duration::from_millis(200),
        thread_inbox_capacity: 8,
        ..ConnectionConfig::default()
    }
}

pub(crate) async fn pair(cfg: ConnectionConfig) -> (Connection, Server) {
    let (client_io, server_io) = tokio::io::duplex(256 * 1024);
    let (cr, cw) = split(client_io);
    let (sr, sw) = split(server_io);
    let mut server = Server::new(LineReader::new(sr, 1 << 20), sw);
    let (conn, ()) = tokio::join!(
        async { Connection::connect(cr, cw, cfg, None).await.unwrap() },
        server.handshake()
    );
    (conn, server)
}

pub(crate) async fn open(conn: &Connection, server: &mut Server, thread_id: &str) -> ThreadInbox {
    let params = ThreadStartParams::default();
    let (open, answer) = tokio::join!(
        conn.open_thread("thread/start", &params, Duration::from_secs(5)),
        server.answer_thread_start(thread_id)
    );
    drop(answer);
    let (resp, inbox) = open.unwrap();
    assert_eq!(resp.thread.id, thread_id);
    inbox
}

#[tokio::test(start_paused = true)]
async fn compaction_lifecycle_keeps_wire_order_after_prompt_reply_timeout() {
    let thread = "synthetic-thread";
    let (conn, mut server) = pair(fast_config()).await;
    let mut inbox = open(&conn, &mut server, thread).await;
    let fleet = fleet_core::TurnId::new();
    let start = conn
        .submit_turn_start(
            conn.reserve().await.unwrap(),
            &TurnStartParams {
                service_tier: "default",
                thread_id: thread.into(),
                client_user_message_id: Some(fleet),
                input: Vec::new(),
                approval_policy: None,
                approvals_reviewer: None,
                sandbox_policy: None,
                collaboration_mode: None,
                model: None,
                effort: None,
                summary: None,
            },
            fleet,
            None,
        )
        .unwrap();
    let request = server.expect("turn/start").await;
    assert!(matches!(
        start
            .response::<TurnStartResponse>(Duration::from_millis(1))
            .await,
        Err(CodexError::Timeout { .. })
    ));
    server
        .send(note(
            "turn/completed",
            thread,
            json!({"turn": {"id": "synthetic-old", "status": "interrupted"}}),
        ))
        .await;
    server
        .reply(
            &request,
            json!({"turn": {"id": "synthetic-prompt", "status": "inProgress"}}),
        )
        .await;
    server
        .send(note(
            "turn/started",
            thread,
            json!({"turn": {"id": "synthetic-system", "status": "inProgress"}}),
        ))
        .await;

    let frames = tokio::time::timeout(Duration::from_secs(5), async {
        [inbox.recv().await, inbox.recv().await, inbox.recv().await]
    })
    .await
    .expect("three ordered lifecycle frames");
    assert!(
        matches!(&frames[0], Some(Inbound::Notification { method, .. }) if method == "turn/completed")
    );
    assert!(
        matches!(&frames[1], Some(Inbound::TurnAccepted { fleet: accepted, native }) if *accepted == fleet && native == "synthetic-prompt")
    );
    assert!(
        matches!(&frames[2], Some(Inbound::Notification { method, .. }) if method == "turn/started")
    );
}

#[tokio::test(start_paused = true)]
async fn compaction_preflight_refuses_an_open_observation_gap() {
    let (conn, mut server) = pair(fast_config()).await;
    let params = ThreadStartParams::default();
    let (opened, ()) = tokio::join!(
        conn.open_thread("thread/start", &params, Duration::from_secs(5)),
        async {
            let request = server.expect("thread/start").await;
            server
                .send(note(
                    "thread/status/changed",
                    "synthetic-thread",
                    json!({"status": {"type": "active"}}),
                ))
                .await;
            server
                .reply(&request, json!({"thread": {"id": "synthetic-thread"}}))
                .await;
        }
    );
    let (_thread, _inbox) = opened.unwrap();
    assert!(conn.compaction_revision("synthetic-thread").is_none());
}

#[tokio::test(start_paused = true)]
async fn compaction_preflight_keeps_an_unrelated_live_thread_eligible() {
    let (conn, mut server) = pair(fast_config()).await;
    let live_thread = "synthetic-live";
    let opening_thread = "synthetic-opening";
    let _live_inbox = open(&conn, &mut server, live_thread).await;
    let revision = conn.compaction_revision(live_thread).unwrap();
    let params = ThreadStartParams::default();
    let (opened, ()) = tokio::join!(
        conn.open_thread(client::THREAD_START, &params, Duration::from_secs(5)),
        async {
            let request =
                tokio::time::timeout(Duration::from_secs(5), server.expect(client::THREAD_START))
                    .await
                    .unwrap();
            server
                .send(note(
                    "thread/status/changed",
                    opening_thread,
                    json!({"status": {"type": "active"}}),
                ))
                .await;
            server
                .reply(&request, json!({"thread": {"id": opening_thread}}))
                .await;
        }
    );
    let (_thread, _opening_inbox) = opened.unwrap();
    assert!(conn.compaction_revision(opening_thread).is_none());
    let receipt = conn
        .submit_compaction(conn.reserve().await.unwrap(), live_thread, revision)
        .expect("a known-thread gap does not invalidate the live thread");
    let request = tokio::time::timeout(
        Duration::from_secs(5),
        server.expect(client::THREAD_COMPACT_START),
    )
    .await
    .unwrap();
    assert_eq!(request["params"]["threadId"], live_thread);
    server.reply(&request, json!({})).await;
    assert_eq!(
        receipt
            .request
            .response::<Value>(Duration::from_secs(5))
            .await
            .unwrap(),
        json!({})
    );
}

#[tokio::test(start_paused = true)]
async fn unattributed_notifications_record_a_gap_only_for_marked_threads() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut first = open(&conn, &mut server, "marked-first").await;
    let mut second = open(&conn, &mut server, "marked-second").await;
    let mut healthy = open(&conn, &mut server, "healthy-thread").await;
    first.history().set_marker_held(true);
    second.history().set_marker_held(true);

    server
        .send(note(
            "item/plan/delta",
            first.thread_id(),
            json!({"delta": "plan"}),
        ))
        .await;
    server
        .send(note("synthetic/barrier", first.thread_id(), json!({})))
        .await;
    first.recv().await.unwrap();
    assert!(first.history().notification_gap());
    assert!(!second.history().notification_gap());
    assert!(!healthy.history().notification_gap());

    server
        .send(json!({"method": "item/completed", "params": {
            "turnId": "synthetic-turn",
            "item": {"type": "agentMessage", "id": "synthetic-item", "text": "answer"}
        }}))
        .await;
    for inbox in [&mut first, &mut second, &mut healthy] {
        server
            .send(note("thread/closed", inbox.thread_id(), json!({})))
            .await;
        inbox.recv().await.unwrap();
        assert!(inbox.confirms_close());
    }
    assert!(first.history().notification_gap());
    assert!(second.history().notification_gap());
    assert!(!healthy.history().notification_gap());
}

#[tokio::test(start_paused = true)]
async fn oversized_conversation_frame_invalidates_only_its_own_fence() {
    let mut config = fast_config();
    config.max_line_bytes = 4096;
    let (conn, mut server) = pair(config).await;
    let source = "synthetic-source";
    let sibling = "synthetic-sibling";
    let mut source_inbox = open(&conn, &mut server, source).await;
    let mut sibling_inbox = open(&conn, &mut server, sibling).await;
    let frame = format!(
        "{{\"method\":\"item/completed\",\"params\":{{\"conversationId\":\"{source}\",\"item\":\"{}\"}}}}\n",
        "x".repeat(5000)
    );
    server.send_raw(frame.as_bytes()).await;
    for thread in [source, sibling] {
        server.send(note("thread/closed", thread, json!({}))).await;
    }
    source_inbox.recv().await.unwrap();
    sibling_inbox.recv().await.unwrap();
    assert!(!source_inbox.confirms_close());
    assert!(sibling_inbox.confirms_close());
}

#[tokio::test(start_paused = true)]
async fn oversized_compaction_read_invalidates_only_its_thread_fence() {
    let mut config = fast_config();
    config.max_line_bytes = 4096;
    let (conn, mut server) = pair(config).await;
    let source = "synthetic-source";
    let sibling = "synthetic-sibling";
    let mut source_inbox = open(&conn, &mut server, source).await;
    let mut sibling_inbox = open(&conn, &mut server, sibling).await;
    let revision = conn.compaction_revision(sibling).unwrap();
    let (result, ()) = tokio::join!(
        conn.read_thread_for_compaction(source, Duration::from_secs(5)),
        async {
            let read = server.expect(client::THREAD_READ).await;
            assert_eq!(read["params"]["threadId"], source);
            server
                .reply(&read, json!({"history": "x".repeat(5000)}))
                .await;
        }
    );
    assert!(result.is_err());
    assert_eq!(conn.compaction_revision(sibling), Some(revision));
    assert!(conn.compaction_revision(source).is_none());
    for thread in [source, sibling] {
        server.send(note("thread/closed", thread, json!({}))).await;
    }
    source_inbox.recv().await.unwrap();
    sibling_inbox.recv().await.unwrap();
    assert!(!source_inbox.confirms_close());
    assert!(sibling_inbox.confirms_close());
}

#[tokio::test(start_paused = true)]
async fn compaction_preflight_refuses_an_observation_gap_after_open() {
    let (conn, mut server) = pair(fast_config()).await;
    let thread = "synthetic-thread";
    let _inbox = open(&conn, &mut server, thread).await;
    let revision = conn.compaction_revision(thread).unwrap();
    let params = ThreadIdParams {
        thread_id: thread.into(),
    };
    let (snapshot, ()) = tokio::join!(
        conn.request::<_, Value>(client::THREAD_READ, &params, Duration::from_secs(5)),
        async {
            let read = server.expect(client::THREAD_READ).await;
            server.send(json!({"method": "thread/status/changed", "params": {"status": {"type": "active"}}})).await;
            server.reply(&read, json!({})).await;
        }
    );
    snapshot.unwrap();
    assert!(matches!(
        conn.submit_compaction(conn.reserve().await.unwrap(), thread, revision),
        Err(HarnessError::Busy)
    ));
    assert!(conn.compaction_revision(thread).is_none());
}

#[tokio::test(start_paused = true)]
async fn compaction_close_proof_does_not_follow_a_reused_route() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut first = open(&conn, &mut server, "synthetic-thread").await;
    server
        .send(note("thread/closed", "synthetic-thread", json!({})))
        .await;
    let _ = first.recv().await.unwrap();
    assert!(conn.confirmed_thread_close("synthetic-thread"));
    drop(first);
    let mut second = open(&conn, &mut server, "synthetic-thread").await;
    server
        .send(note("thread/closed", "synthetic-thread", json!({})))
        .await;
    let _ = second.recv().await.unwrap();
    assert!(!conn.confirmed_thread_close("synthetic-thread"));
}

#[tokio::test(start_paused = true)]
async fn compaction_unsubscribe_responses_and_transport_loss_are_not_unload_proof() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut inbox = open(&conn, &mut server, "synthetic-thread").await;
    for status in ["notLoaded", "unsubscribed", "notSubscribed"] {
        let params = ThreadIdParams {
            thread_id: "synthetic-thread".into(),
        };
        let (response, ()) = tokio::join!(
            conn.request::<_, Value>(client::THREAD_UNSUBSCRIBE, &params, Duration::from_secs(5)),
            async {
                let request = server.expect("thread/unsubscribe").await;
                assert_eq!(request["params"]["threadId"], "synthetic-thread");
                server.reply(&request, json!({"status": status})).await;
            }
        );
        assert_eq!(response.unwrap()["status"], status);
        assert!(!conn.confirmed_thread_close("synthetic-thread"), "{status}");
    }
    drop(server);
    assert!(inbox.recv().await.is_none());
    assert!(conn.is_closed());
    assert!(!conn.confirmed_thread_close("synthetic-thread"));
}

fn note(method: &str, thread: &str, extra: Value) -> Value {
    let mut params = json!({"threadId": thread});
    if let (Some(p), Value::Object(e)) = (params.as_object_mut(), extra) {
        p.extend(e);
    }
    json!({"method": method, "params": params, "emittedAtMs": 1})
}

#[tokio::test]
async fn handshake_sends_initialize_then_initialized_without_jsonrpc_member() {
    let (conn, _server) = pair(fast_config()).await;
    assert_eq!(conn.server_info().unwrap().user_agent, "fake/0.0.0");
    assert!(!conn.is_closed());
}

#[tokio::test(start_paused = true)]
async fn lost_fork_replies_archive_only_the_late_child() {
    for method in [client::THREAD_FORK, client::THREAD_START] {
        assert_late_fork_reply_is_recorded(method).await;
    }
}

async fn assert_late_fork_reply_is_recorded(method: &'static str) {
    let (conn, mut server) = pair(fast_config()).await;
    let fork_conn = conn.clone();
    let (mut sink, _events) = fleet_harness::sink::channel(1);
    let recorded = Arc::new(Mutex::new(None));
    let capture = Arc::clone(&recorded);
    sink.set_fork_native_recorder(move |native| {
        *capture.lock() = native.id;
        async { Ok(()) }
    });
    let fork = tokio::spawn(async move {
        fork_conn
            .open_fork_thread(
                method,
                &json!({}),
                Duration::from_secs(1),
                ForkOpen {
                    source: "source".into(),
                    sink,
                    extra: Value::Null,
                },
            )
            .await
    });
    let request = tokio::time::timeout(Duration::from_secs(5), server.expect(method))
        .await
        .unwrap();
    assert!(matches!(
        fork.await.unwrap(),
        Err(CodexError::Timeout { .. })
    ));
    conn.notify("test/next", Option::<&Value>::None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), server.expect("test/next"))
        .await
        .unwrap();

    server
        .reply(&request, json!({"thread": {"id": "late-child"}}))
        .await;
    for cleanup in [client::THREAD_ARCHIVE, client::THREAD_UNSUBSCRIBE] {
        let request = tokio::time::timeout(Duration::from_secs(5), server.expect(cleanup))
            .await
            .unwrap();
        assert_eq!(request["params"]["threadId"], "late-child");
        assert_eq!(recorded.lock().as_deref(), Some("late-child"));
        server.reply(&request, json!({})).await;
    }
    assert!(!conn.is_closed());
}

#[tokio::test]
async fn skills_changed_is_a_connection_level_signal_not_a_thread_frame() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut early = conn.skills_changes();
    let mut inbox = open(&conn, &mut server, "th-1").await;
    // Three notifications (the signal carries the latest generation, so a
    // listener that was busy wakes once) ...
    for _ in 0..3 {
        server.send(json!({"method": "skills/changed"})).await;
    }
    tokio::time::timeout(Duration::from_secs(2), early.changed())
        .await
        .expect("the signal fires")
        .unwrap();
    // ... and a listener that subscribes later does not see old changes.
    let mut late = conn.skills_changes();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), late.changed())
            .await
            .is_err()
    );
    // It reaches no thread and is not counted as an unknown or ignored frame.
    server
        .send(note("item/started", "th-1", json!({"item": {"type": "x"}})))
        .await;
    assert!(
        matches!(inbox.recv().await, Some(Inbound::Notification { method, .. }) if method == "item/started")
    );
    let stats = conn.stats();
    assert_eq!(stats.connection_level_notifications, 3);
    assert_eq!(stats.unknown_thread_frames, 0);
    assert_eq!(stats.ignored_notifications, 0);
}

#[tokio::test]
async fn out_of_order_responses_reach_the_right_callers() {
    let (conn, mut server) = pair(fast_config()).await;
    let a = {
        let conn = conn.clone();
        tokio::spawn(async move {
            conn.request::<_, Value>(
                "config/read",
                &json!({"which": "a"}),
                Duration::from_secs(5),
            )
            .await
        })
    };
    let b = {
        let conn = conn.clone();
        tokio::spawn(async move {
            conn.request::<_, Value>(
                "config/read",
                &json!({"which": "b"}),
                Duration::from_secs(5),
            )
            .await
        })
    };
    let first = server.recv().await;
    let second = server.recv().await;
    // Answer in reverse order.
    for req in [&second, &first] {
        let which = req["params"]["which"].clone();
        server
            .send(json!({"id": req["id"], "result": {"echo": which}}))
            .await;
    }
    let (ra, rb) = (a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
    assert_eq!(ra["echo"], "a");
    assert_eq!(rb["echo"], "b");
}

#[tokio::test]
async fn rpc_errors_and_timeouts_are_reported_and_cleaned_up() {
    let (conn, mut server) = pair(fast_config()).await;
    let call = tokio::spawn({
        let conn = conn.clone();
        async move {
            conn.request::<_, Value>("turn/start", &json!({}), Duration::from_secs(5))
                .await
        }
    });
    let req = server.recv().await;
    server
        .send(json!({"id": req["id"], "error": {"code": -32600, "message": "nope"}}))
        .await;
    let err = call.await.unwrap().unwrap_err();
    assert!(
        matches!(err, CodexError::Rpc { method: "turn/start", ref error } if error.code == -32600)
    );

    // Timeout: no answer.
    let err = conn
        .request::<_, Value>("turn/start", &json!({}), Duration::from_millis(50))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        CodexError::Timeout {
            method: "turn/start"
        }
    ));
    let late = server.recv().await;
    assert!(
        conn.inner.pending.lock().is_empty(),
        "timed-out request left a pending entry"
    );
    // A late answer is ignored without harm.
    server.send(json!({"id": late["id"], "result": {}})).await;
    let empty = json!({});
    let (ok, ()) = tokio::join!(
        conn.request::<_, Value>("config/read", &empty, Duration::from_secs(5)),
        async {
            let r = server.recv().await;
            server
                .send(json!({"id": r["id"], "result": {"fine": true}}))
                .await;
        }
    );
    let ok = ok.unwrap();
    assert_eq!(ok["fine"], true);
}

#[tokio::test]
async fn interleaved_notifications_route_by_thread_id() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    let mut b = open(&conn, &mut server, "thread-b").await;
    assert_eq!(conn.thread_count(), 2);

    for (thread, text) in [
        ("thread-a", "a1"),
        ("thread-b", "b1"),
        ("thread-a", "a2"),
        ("thread-b", "b2"),
    ] {
        server
            .send(note(
                "item/agentMessage/delta",
                thread,
                json!({"itemId": "i", "delta": text}),
            ))
            .await;
    }
    let texts = |frames: Vec<Inbound>| -> Vec<String> {
        frames
            .into_iter()
            .map(|f| match f {
                Inbound::Notification { params, .. } => {
                    let v: Value = serde_json::from_str(params.unwrap().get()).unwrap();
                    v["delta"].as_str().unwrap().to_owned()
                }
                other => panic!("unexpected frame: {other:?}"),
            })
            .collect()
    };
    let got_a = vec![a.recv().await.unwrap(), a.recv().await.unwrap()];
    let got_b = vec![b.recv().await.unwrap(), b.recv().await.unwrap()];
    assert_eq!(texts(got_a), ["a1", "a2"]);
    assert_eq!(texts(got_b), ["b1", "b2"]);
}

#[tokio::test]
async fn frames_for_unknown_threads_are_dropped_and_counted() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    server
        .send(note(
            "turn/started",
            "ghost",
            json!({"turn": {"id": "t", "status": "inProgress"}}),
        ))
        .await;
    // Known-and-ignored notification: filtered in the reader.
    server
        .send(note(
            "thread/status/changed",
            "thread-a",
            json!({"status": {"type": "idle"}}),
        ))
        .await;
    // Connection-level notification (no thread id).
    server
        .send(json!({"method": "configWarning", "params": {"summary": "x"}}))
        .await;
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t", "status": "inProgress"}}),
        ))
        .await;
    let Inbound::Notification { method, .. } = a.recv().await.unwrap() else {
        panic!("expected notification");
    };
    assert_eq!(method, "turn/started");
    let stats = conn.stats();
    assert_eq!(stats.unknown_thread_frames, 1);
    assert_eq!(stats.ignored_notifications, 2); // thread/status/changed + configWarning
}

#[tokio::test]
async fn unknown_notification_methods_are_still_delivered() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    server
        .send(note("brand/new/thing", "thread-a", json!({"x": 1})))
        .await;
    let Inbound::Notification { method, .. } = a.recv().await.unwrap() else {
        panic!("expected notification");
    };
    assert_eq!(method, "brand/new/thing");
}

#[tokio::test]
async fn server_request_is_delivered_and_the_exact_reply_is_written() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    server
        .send(
            json!({"id": 0, "method": "item/commandExecution/requestApproval",
                     "params": {"threadId": "thread-a", "turnId": "u", "itemId": "exec-1"}}),
        )
        .await;
    let Inbound::Request { id, method, .. } = a.recv().await.unwrap() else {
        panic!("expected request");
    };
    assert_eq!(method, "item/commandExecution/requestApproval");
    conn.respond(&id, &json!({"decision": "accept"}))
        .await
        .unwrap();
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "accept"}})
    );
    conn.respond_error(&RequestId::Str("s".into()), &RpcError::internal("boom"))
        .await
        .unwrap();
    assert_eq!(
        server.recv().await,
        json!({"id": "s", "error": {"code": -32603, "message": "boom"}})
    );
}

#[tokio::test]
async fn server_request_for_an_unknown_thread_is_answered_fail_closed() {
    let (_conn, mut server) = pair(fast_config()).await;
    server
        .send(
            json!({"id": 7, "method": "item/commandExecution/requestApproval",
                     "params": {"threadId": "sub-agent-thread", "itemId": "x"}}),
        )
        .await;
    assert_eq!(
        server.recv().await,
        json!({"id": 7, "result": {"decision": "decline"}})
    );
    server
        .send(json!({"id": 8, "method": "item/tool/call",
                     "params": {"threadId": "nope", "tool": "t", "arguments": {}}}))
        .await;
    let reply = server.recv().await;
    assert_eq!(reply["id"], 8);
    assert_eq!(reply["result"]["success"], false);
    server
        .send(json!({"id": 9, "method": "account/chatgptAuthTokens/refresh", "params": {}}))
        .await;
    let reply = server.recv().await;
    assert_eq!(reply["error"]["code"], -32601);
}

#[tokio::test]
async fn interrupt_request_is_written_with_thread_and_turn() {
    let (conn, mut server) = pair(fast_config()).await;
    let _a = open(&conn, &mut server, "thread-a").await;
    let params = TurnInterruptParams {
        thread_id: "thread-a".into(),
        turn_id: "turn-1".into(),
    };
    let (res, ()) = tokio::join!(
        conn.request::<_, Value>("turn/interrupt", &params, Duration::from_secs(5)),
        async {
            let req = server.recv().await;
            assert_eq!(
                req["params"],
                json!({"threadId": "thread-a", "turnId": "turn-1"})
            );
            assert_eq!(req["method"], "turn/interrupt");
            server.send(json!({"id": req["id"], "result": {}})).await;
        }
    );
    res.unwrap();
}

#[tokio::test]
async fn eof_fails_pending_requests_and_ends_every_inbox() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    let mut b = open(&conn, &mut server, "thread-b").await;
    let pending = tokio::spawn({
        let conn = conn.clone();
        async move {
            conn.request::<_, Value>("turn/start", &json!({}), Duration::from_secs(30))
                .await
        }
    });
    let _ = server.recv().await; // request is in flight
    // A frame queued before EOF must still be delivered.
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t"}}),
        ))
        .await;
    drop(server); // child exit: both directions close

    let err = pending.await.unwrap().unwrap_err();
    assert!(matches!(err, CodexError::Closed(_)), "{err:?}");
    assert!(matches!(a.recv().await, Some(Inbound::Notification { .. })));
    assert!(a.recv().await.is_none());
    assert!(b.recv().await.is_none());
    assert!(conn.is_closed());
    assert!(conn.closed_reason().unwrap().contains("closed"));
    // New requests fail fast.
    let err = conn
        .request::<_, Value>("x", &json!({}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(err, CodexError::Closed(_)));
}

#[tokio::test]
async fn oversized_line_is_skipped_and_the_connection_survives() {
    let mut cfg = fast_config();
    cfg.max_line_bytes = 4096;
    let (conn, mut server) = pair(cfg).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    let mut huge = br#"{"method":"item/agentMessage/delta","params":{"threadId":"thread-a","itemId":"i","delta":""#.to_vec();
    huge.extend(std::iter::repeat_n(b'x', 1 << 20));
    huge.extend_from_slice(b"\"}}\n");
    server.send_raw(&huge).await;
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t"}}),
        ))
        .await;
    let Inbound::Notification { method, .. } = a.recv().await.unwrap() else {
        panic!("expected notification");
    };
    assert_eq!(method, "turn/started");
    assert_eq!(conn.stats().oversized_lines, 1);
    assert!(!conn.is_closed());
}

#[tokio::test]
async fn oversized_server_request_is_answered_fail_closed() {
    // Regression (Gate 2b nit): an oversized *request* was dropped silently and
    // Codex waited for the answer forever.
    let mut cfg = fast_config();
    cfg.max_line_bytes = 4096;
    let (conn, mut server) = pair(cfg).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    for (id, method, expected) in [
        (
            7,
            "item/commandExecution/requestApproval",
            json!({"id": 7, "result": {"decision": "decline"}}),
        ),
        (
            8,
            "item/permissions/requestApproval",
            json!({"id": 8, "result": {"permissions": {}, "scope": "turn"}}),
        ),
    ] {
        let mut huge = format!(
            r#"{{"id":{id},"method":"{method}","params":{{"threadId":"thread-a","command":""#
        )
        .into_bytes();
        huge.extend(std::iter::repeat_n(b'x', 1 << 20));
        huge.extend_from_slice(b"\"}}\n");
        server.send_raw(&huge).await;
        assert_eq!(server.recv().await, expected);
    }
    // An oversized *notification* is dropped without an answer, and the
    // session still gets what follows.
    let mut huge =
        br#"{"method":"item/agentMessage/delta","params":{"threadId":"thread-a","delta":""#
            .to_vec();
    huge.extend(std::iter::repeat_n(b'x', 1 << 20));
    huge.extend_from_slice(b"\"}}\n");
    server.send_raw(&huge).await;
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t"}}),
        ))
        .await;
    let Inbound::Notification { method, .. } = a.recv().await.unwrap() else {
        panic!("expected notification");
    };
    assert_eq!(method, "turn/started");
    assert_eq!(conn.stats().oversized_lines, 3);
    assert!(!conn.is_closed());
}

#[test]
fn sniffing_a_truncated_request_envelope() {
    let sniff = |s: &str| sniff_server_request(s.as_bytes());
    assert_eq!(
        sniff(r#"{"method":"x/y","id":5,"params":{"threadId":"t","id":99}"#),
        Some((RequestId::Int(5), "x/y".to_owned()))
    );
    assert_eq!(
        sniff(r#"{"id":"abc","method":"x/y","params":{"#),
        Some((RequestId::Str("abc".to_owned()), "x/y".to_owned()))
    );
    // A nested id after `params` is not the envelope's.
    assert_eq!(sniff(r#"{"method":"x/y","params":{"id":5,"#), None);
    // Notifications and responses carry no request id / method pair.
    assert_eq!(sniff(r#"{"method":"x/y","params":{"threadId":"t""#), None);
    assert_eq!(sniff(r#"{"id":5,"result":{"a":"#), None);
    assert_eq!(sniff(r#"{"id":5,"method":"a\"b","params""#), None);
    assert_eq!(sniff("not json"), None);
}

#[tokio::test]
async fn a_thread_already_owned_by_another_session_is_refused_not_stolen() {
    // Regression (Gate 2b nit): a duplicate native id replaced the first
    // session's route, so it silently stopped receiving events.
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    let params = ThreadStartParams::default();
    let (second, answered) = tokio::join!(
        conn.open_thread("thread/start", &params, Duration::from_secs(5)),
        server.answer_thread_start("thread-a")
    );
    drop(answered);
    assert!(matches!(second, Err(CodexError::Busy(t)) if t == "thread-a"));
    assert!(matches!(
        HarnessError::from(CodexError::Busy("t".into())),
        HarnessError::Busy
    ));
    assert_eq!(conn.thread_count(), 1);
    // The owner still receives its events.
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t"}}),
        ))
        .await;
    assert!(matches!(a.recv().await, Some(Inbound::Notification { .. })));
    // Once the owner is gone the id can be opened again.
    drop(a);
    let _again = open(&conn, &mut server, "thread-a").await;
}

#[tokio::test]
async fn send_nowait_queues_a_request_whose_response_is_ignored() {
    let (conn, mut server) = pair(fast_config()).await;
    conn.send_nowait(
        "thread/unsubscribe",
        &crate::protocol::requests::ThreadIdParams {
            thread_id: "t".into(),
        },
    );
    let req = server.expect("thread/unsubscribe").await;
    server.reply(&req, json!({})).await;
    // The connection is unaffected by the unmatched response.
    let _a = open(&conn, &mut server, "thread-a").await;
    assert!(!conn.is_closed());
}

#[tokio::test]
async fn u2028_inside_a_string_does_not_split_the_frame() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    let delta = "line\u{2028}sep\u{2029}end";
    // serde_json writes U+2028 raw (it is valid JSON), which is exactly what
    // naive line readers choke on.
    server
        .send(note(
            "item/agentMessage/delta",
            "thread-a",
            json!({"itemId": "i", "delta": delta}),
        ))
        .await;
    let Inbound::Notification { params, .. } = a.recv().await.unwrap() else {
        panic!("expected notification");
    };
    let v: Value = serde_json::from_str(params.unwrap().get()).unwrap();
    assert_eq!(v["delta"], delta);
    assert_eq!(conn.stats().invalid_frames, 0);
}

#[tokio::test]
async fn invalid_lines_are_counted_and_skipped() {
    let (conn, mut server) = pair(fast_config()).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    server.send_raw(b"this is not json\n\n{}\n").await;
    server
        .send(note(
            "turn/started",
            "thread-a",
            json!({"turn": {"id": "t"}}),
        ))
        .await;
    assert!(matches!(a.recv().await, Some(Inbound::Notification { .. })));
    assert_eq!(conn.stats().invalid_frames, 2); // garbage + `{}`
}

#[tokio::test]
async fn full_inbox_drops_deltas_but_not_lifecycle_frames() {
    let mut cfg = fast_config();
    cfg.thread_inbox_capacity = 2;
    cfg.stall_timeout = Duration::from_secs(5);
    let (conn, mut server) = pair(cfg).await;
    let mut a = open(&conn, &mut server, "thread-a").await;
    for i in 0..10 {
        server
            .send(note(
                "item/agentMessage/delta",
                "thread-a",
                json!({"itemId": "i", "delta": format!("{i}")}),
            ))
            .await;
    }
    server
        .send(note(
            "turn/completed",
            "thread-a",
            json!({"turn": {"id": "t", "status": "completed"}}),
        ))
        .await;
    // Let the reader hit the full inbox, then drain.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut methods = Vec::new();
    while let Ok(Some(Inbound::Notification { method, .. })) =
        tokio::time::timeout(Duration::from_millis(100), a.recv()).await
    {
        methods.push(method.to_string());
    }
    assert_eq!(methods.last().map(String::as_str), Some("turn/completed"));
    assert!(conn.stats().deltas_dropped >= 7, "{:?}", conn.stats());
}

#[tokio::test]
async fn stalled_consumer_loses_its_route_without_blocking_other_threads() {
    let mut cfg = fast_config();
    cfg.thread_inbox_capacity = 1;
    cfg.stall_timeout = Duration::from_millis(100);
    let (conn, mut server) = pair(cfg).await;
    let mut stuck = open(&conn, &mut server, "stuck").await;
    let mut live = open(&conn, &mut server, "live").await;
    // Two lifecycle frames fill and then block the stuck inbox.
    for _ in 0..2 {
        server
            .send(note("turn/started", "stuck", json!({"turn": {"id": "t"}})))
            .await;
    }
    server
        .send(note("turn/started", "live", json!({"turn": {"id": "t"}})))
        .await;
    let got = tokio::time::timeout(Duration::from_secs(2), live.recv())
        .await
        .unwrap();
    assert!(got.is_some(), "healthy thread was blocked by a stuck one");
    assert_eq!(conn.stats().stalled_routes, 1);
    // The stuck thread's inbox drains what it has, then reports end of stream.
    assert!(stuck.recv().await.is_some());
    assert!(stuck.recv().await.is_none());
}

#[tokio::test]
async fn dropping_an_inbox_unregisters_the_route() {
    let (conn, mut server) = pair(fast_config()).await;
    let a = open(&conn, &mut server, "thread-a").await;
    assert_eq!(conn.thread_count(), 1);
    drop(a);
    assert_eq!(conn.thread_count(), 0);
}

#[tokio::test]
async fn late_thread_open_response_after_timeout_is_unsubscribed() {
    let (conn, mut server) = pair(fast_config()).await;
    let params = ThreadStartParams::default();
    let err = conn
        .open_thread("thread/start", &params, Duration::from_millis(50))
        .await
        .unwrap_err();
    assert!(matches!(err, CodexError::Timeout { .. }));
    let req = server.recv().await;
    server
        .send(json!({"id": req["id"], "result": {"thread": {"id": "orphan"}}}))
        .await;
    let unsub = server.recv().await;
    assert_eq!(unsub["method"], "thread/unsubscribe");
    assert_eq!(unsub["params"], json!({"threadId": "orphan"}));
    assert_eq!(conn.thread_count(), 0);
}

#[tokio::test]
async fn close_shuts_the_write_half_so_the_child_sees_eof() {
    let (conn, mut server) = pair(fast_config()).await;
    conn.close("test");
    let mut rest = Vec::new();
    // The write half is shut down: the server reads EOF.
    let n = tokio::time::timeout(
        Duration::from_secs(2),
        server.read.inner_mut().read_to_end(&mut rest),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(n, rest.len());
    assert!(conn.is_closed());
}

/// A submitted request whose wait is dropped (the waiting task cancelled)
/// or times out is forgotten: no pending entry is left behind.
#[tokio::test]
async fn a_submitted_request_whose_wait_is_dropped_is_forgotten() {
    let (conn, mut server) = pair(fast_config()).await;
    let slot = conn.reserve().await.unwrap();
    let submitted = conn.submit(slot, "turn/start", &json!({})).unwrap();
    assert_eq!(conn.inner.pending.lock().len(), 1);
    let waiting =
        tokio::spawn(async move { submitted.response::<Value>(Duration::from_secs(30)).await });
    let sent = server.recv().await;
    assert_eq!(sent["method"], "turn/start");
    waiting.abort();
    let _ = waiting.await;
    assert_eq!(
        conn.inner.pending.lock().len(),
        0,
        "the cancelled wait forgot it"
    );

    let slot = conn.reserve().await.unwrap();
    let submitted = conn.submit(slot, "turn/start", &json!({})).unwrap();
    let timed_out = submitted.response::<Value>(Duration::from_millis(20)).await;
    assert!(
        matches!(timed_out, Err(CodexError::Timeout { .. })),
        "{timed_out:?}"
    );
    assert_eq!(
        conn.inner.pending.lock().len(),
        0,
        "the timed-out wait forgot it"
    );
}

#[tokio::test(start_paused = true)]
async fn a_retained_start_request_accepts_a_reply_after_the_first_wait() {
    let (conn, mut server) = pair(fast_config()).await;
    let slot = conn.reserve().await.unwrap();
    let mut submitted = conn.submit(slot, "turn/start", &json!({})).unwrap();
    let request = server.expect("turn/start").await;
    let first = tokio::time::timeout(Duration::from_millis(20), submitted.receive::<Value>()).await;
    assert!(first.is_err());
    let result = json!({"turn": {"id": "native-turn", "status": "inProgress"}});
    server.reply(&request, result.clone()).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), submitted.receive::<Value>())
            .await
            .unwrap()
            .unwrap(),
        result
    );
}
