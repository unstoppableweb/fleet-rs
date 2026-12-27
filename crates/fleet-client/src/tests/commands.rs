//! A session's skills and commands over the wire: `session_commands`,
//! `open_session_with(include_commands)` and `OpenedSession::take_commands`.

use fleet_core::commands::{CommandInfo, CommandKind, CommandSyntax, SessionCommands};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::{SessionId, Timestamp};
use fleet_protocol::{
    EventBody, EventEnvelope, RequestBody, ResponseBody, ServerMessage, SessionOpened,
    SubscriptionId,
};
use tokio::io::DuplexStream;

use super::{Fake, Script, TOKEN, cursor};
use crate::{Client, ClientError, ConnectOptions, OpenOptions, SubscriptionItem, TranscriptChange};

async fn pair_with(script: Script) -> (Client, Fake<DuplexStream>) {
    pair_with_options(script, &ConnectOptions::default()).await
}

async fn pair_with_options(
    script: Script,
    options: &ConnectOptions,
) -> (Client, Fake<DuplexStream>) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let server = tokio::spawn(async move { Fake::accept(b, &script).await });
    let client = Client::handshake_over(a, TOKEN, options)
        .await
        .expect("handshake");
    let fake = server.await.unwrap().expect("server accepted");
    (client, fake)
}

fn session(id: SessionId) -> Session {
    Session {
        pinned: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: None,
        worktree_id: None,
        cwd: "/".into(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "t".into(),
        state: SessionState::Idle,
        native: NativeRef::default(),
        created_at: Timestamp(1),
        last_active_at: Timestamp(1),
        tab_order: 1,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn set(id: SessionId, rev: u64, names: &[&str]) -> SessionCommands {
    SessionCommands {
        session: id,
        project: None,
        rev,
        loaded: true,
        syntax: CommandSyntax::Dollar,
        commands: names
            .iter()
            .map(|n| CommandInfo::new(*n, CommandKind::Skill).described("d"))
            .collect(),
        truncated: false,
    }
}

fn opened(id: SessionId, sub: u64, commands: Option<SessionCommands>) -> ResponseBody {
    ResponseBody::SessionOpened(SessionOpened {
        session: session(id),
        items: Vec::new(),
        before: None,
        sub: SubscriptionId(sub),
        cursor: cursor(5),
        event_seq: 0,
        pending_approvals: Vec::new(),
        capabilities: None,
        commands: commands.map(Box::new),
    })
}

#[tokio::test]
async fn session_commands_asks_for_the_set_and_returns_it() {
    let (client, mut fake) = pair_with(Script::default()).await;
    let id = SessionId::new();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.session_commands(id).await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::GetSessionCommands { session: id }
    );
    let answer = set(id, 9, &["review", "ud:lint"]);
    fake.respond(request.id, ResponseBody::SessionCommands(answer.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), answer);
}

#[tokio::test]
async fn session_commands_rejects_an_answer_of_another_kind() {
    let (client, mut fake) = pair_with(Script::default()).await;
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.session_commands(SessionId::new()).await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    let error = call.await.unwrap().unwrap_err();
    assert!(
        matches!(error, ClientError::UnexpectedResponse { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn an_older_daemon_without_the_method_is_unsupported_and_nothing_is_sent() {
    let script = Script::default().without_method("get_session_commands");
    let (client, mut fake) = pair_with(script).await;
    let error = client.session_commands(SessionId::new()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "get_session_commands"
            }
        ),
        "{error:?}"
    );
    // The next thing the daemon sees is the ping, not a commands request.
    let ping = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

/// A plain `open_session` never asks for command events, but the answer's set
/// is still handed over, once.
#[tokio::test]
async fn a_plain_open_session_does_not_opt_in_and_still_hands_over_the_set_once() {
    let (client, mut fake) = pair_with(Script::default()).await;
    let id = SessionId::new();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.open_session(id, 25, true).await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::OpenSession {
            session: id,
            tail: 25,
            include_deltas: true,
            include_commands: false,
        }
    );
    let answer = set(id, 3, &["review"]);
    fake.respond(request.id, opened(id, 7, Some(answer.clone())))
        .await;
    let mut view = call.await.unwrap().unwrap();
    assert_eq!(view.take_commands(), Some(answer));
    assert_eq!(view.take_commands(), None, "taken, not copied");
}

#[tokio::test]
async fn open_session_with_commands_opts_in_and_events_pass_through_the_model() {
    let (client, mut fake) = pair_with(Script::default()).await;
    let id = SessionId::new();
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .open_session_with(
                    id,
                    10,
                    OpenOptions {
                        include_deltas: false,
                        include_commands: true,
                    },
                )
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::OpenSession {
            session: id,
            tail: 10,
            include_deltas: false,
            include_commands: true,
        }
    );
    fake.respond(request.id, opened(id, 7, Some(set(id, 3, &["a"]))))
        .await;
    let mut view = call.await.unwrap().unwrap();
    assert_eq!(view.take_commands().map(|s| s.rev), Some(3));

    // A later change arrives as an ordinary event of the subscription. The
    // transcript model has nothing to do with it (no change is reported), and
    // the caller reads the new set off the item.
    let newer = set(id, 4, &["a", "b"]);
    fake.send(ServerMessage::Event(EventEnvelope {
        sub: SubscriptionId(7),
        cursor: cursor(5),
        body: EventBody::SessionCommands(newer.clone()),
    }))
    .await;
    let mut changes: Vec<TranscriptChange> = Vec::new();
    let item = view.next_item(&mut changes).await.expect("an item");
    assert!(changes.is_empty(), "{changes:?}");
    let SubscriptionItem::Event(envelope) = item else {
        panic!("{item:?}")
    };
    assert_eq!(envelope.body, EventBody::SessionCommands(newer));
}

/// An older daemon's `session_opened` has no `commands`: nothing to take.
#[tokio::test]
async fn a_daemon_that_does_not_know_commands_hands_over_nothing() {
    let (client, mut fake) = pair_with(Script::default()).await;
    let id = SessionId::new();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.open_session(id, 10, false).await }
    });
    let request = fake.request().await;
    fake.respond(request.id, opened(id, 7, None)).await;
    let mut view = call.await.unwrap().unwrap();
    assert_eq!(view.take_commands(), None);
}

#[tokio::test]
async fn conditional_send_options_are_gated_even_for_raw_requests() {
    use fleet_protocol::handshake::feature::{NEXT_TURN, SEND_TURN_OPTIONS};
    use fleet_protocol::request::{SendOptions, SessionStateKind};
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|name| name != SEND_TURN_OPTIONS && name != NEXT_TURN);
    let (client, mut fake) =
        pair_with_options(script, &ConnectOptions::default().held_turn_replies()).await;
    let error = client
        .submit_turn(
            SessionId::new(),
            fleet_core::event::TurnInput::text("must not send"),
            SendOptions::default(),
            fleet_protocol::request::SendTurnIfBusy::Queue,
            fleet_protocol::RequestMeta {
                next_turn: true,
                ..fleet_protocol::RequestMeta::default()
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, ClientError::Daemon(error) if error.unsupported_feature.as_deref() == Some(NEXT_TURN))
    );
    for options in [
        SendOptions {
            if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]),
            steer: false,
        },
        SendOptions {
            steer: true,
            ..SendOptions::default()
        },
    ] {
        let error = client
            .request(RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: SessionId::new(),
                input: fleet_core::event::TurnInput::text("must not send"),
                options,
                source_label: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ClientError::Daemon(e) if e.code == fleet_protocol::ErrorCode::Unsupported && e.message.contains("send_turn.options") && e.message.contains("the person restarts Fleet") && e.unsupported_feature.as_deref() == Some(fleet_protocol::handshake::feature::SEND_TURN_OPTIONS)),
            "{error}"
        );
    }
    // A legacy send still reaches an older daemon over the same connection.
    let session = SessionId::new();
    let turn = fleet_core::TurnId::new();
    let send = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .send_turn(session, fleet_core::event::TurnInput::text("legacy"))
                .await
        }
    });
    let request = fake.request().await;
    assert!(
        matches!(request.body, RequestBody::SendTurn { options, .. } if options == SendOptions::default())
    );
    fake.respond(request.id, ResponseBody::TurnStarted { turn })
        .await;
    assert_eq!(send.await.unwrap().unwrap(), turn);
}

#[tokio::test]
async fn queued_turn_submission_preserves_or_generates_the_send_key() {
    use fleet_core::TurnId;
    use fleet_core::event::TurnInput;
    use fleet_protocol::RequestMeta;
    use fleet_protocol::handshake::feature::QUEUED_TURN_REPLIES;
    use fleet_protocol::request::SendOptions;

    let options = ConnectOptions::default().queued_turn_replies();
    let (client, mut fake) = pair_with_options(Script::default(), &options).await;
    assert!(fake.hello.understands(QUEUED_TURN_REPLIES));
    let session = SessionId::new();
    let mut keys = Vec::new();
    for key in [Some("caller-key"), None, None] {
        let turn = TurnId::new();
        let client = client.clone();
        let call = tokio::spawn(async move {
            let meta = key.map_or_else(RequestMeta::default, RequestMeta::idempotent);
            client
                .submit_turn(
                    session,
                    TurnInput::text("same text"),
                    SendOptions::default(),
                    fleet_protocol::request::SendTurnIfBusy::Queue,
                    meta,
                    None,
                )
                .await
        });
        let request = fake.request().await;
        let sent_key = request.meta.idempotency_key.expect("each send has a key");
        if let Some(key) = key {
            assert_eq!(sent_key, key);
        }
        assert!(!keys.contains(&sent_key));
        keys.push(sent_key);
        fake.respond(
            request.id,
            ResponseBody::TurnQueued {
                turn,
                queue_position: 2,
            },
        )
        .await;
        assert_eq!(
            call.await.unwrap().unwrap(),
            crate::TurnSubmission::Queued {
                turn,
                queue_position: 2
            },
        );
    }
}

#[tokio::test]
async fn held_reply_requires_both_peers_and_request_consent() {
    use fleet_core::{TurnId, event::TurnInput};
    use fleet_protocol::RequestMeta;
    use fleet_protocol::handshake::feature::HELD_TURN_REPLIES;
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy};
    use fleet_protocol::response::HELD_TURN_MESSAGE;

    for (hello, manifest, consent) in [
        (false, true, true),
        (true, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let mut script = Script::default();
        if !manifest {
            script
                .manifest
                .features
                .retain(|name| name != HELD_TURN_REPLIES);
        }
        let mut options = ConnectOptions::default();
        if hello {
            options = options.held_turn_replies();
        }
        let (client, mut fake) = pair_with_options(script, &options).await;
        assert_eq!(fake.hello.understands(HELD_TURN_REPLIES), hello);
        let key = TurnId::new().to_string();
        let mut meta = RequestMeta::idempotent(key.as_str());
        if consent {
            meta.hold_if_busy = true;
            meta.delegate_fallback_key = meta.idempotency_key.take();
        }
        let send = tokio::spawn(async move {
            client
                .request_with(
                    meta,
                    RequestBody::SendTurn {
                        session: SessionId::new(),
                        input: TurnInput::text("go"),
                        options: SendOptions::default(),
                        if_busy: SendTurnIfBusy::Queue,
                        source_label: None,
                    },
                )
                .await
        });
        let request = fake.request().await;
        let hold = hello && manifest && consent;
        assert_eq!(request.meta.hold_if_busy, hold);
        assert_eq!(
            request.meta.idempotency_key.as_deref(),
            (!hold).then_some(key.as_str())
        );
        assert_eq!(
            request.meta.delegate_fallback_key.as_deref(),
            hold.then_some(key.as_str())
        );
        let turn = TurnId::new();
        let reply = if hold {
            ResponseBody::TurnHeld {
                turn,
                message: HELD_TURN_MESSAGE.into(),
            }
        } else {
            ResponseBody::TurnStarted { turn }
        };
        fake.respond(request.id, reply.clone()).await;
        assert_eq!(send.await.unwrap().unwrap(), reply);
    }
}

#[tokio::test]
async fn delegate_keys_and_wait_are_unchanged() {
    use fleet_core::{TurnId, event::TurnInput};
    use fleet_protocol::RequestMeta;
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy};

    let options = ConnectOptions::default()
        .queued_turn_replies()
        .held_turn_replies();
    let (client, mut fake) = pair_with_options(Script::default(), &options).await;
    for (consent, key) in [(false, None), (false, Some("caller-key")), (true, None)] {
        let client = client.clone();
        let call = tokio::spawn(async move {
            let mut meta = key.map_or_else(RequestMeta::default, RequestMeta::idempotent);
            meta.hold_if_busy = consent;
            client
                .submit_turn(
                    SessionId::new(),
                    TurnInput::text("go"),
                    SendOptions::default(),
                    SendTurnIfBusy::Queue,
                    meta,
                    None,
                )
                .await
        });
        let request = fake.request().await;
        assert_eq!(request.meta.hold_if_busy, consent);
        assert_eq!(request.meta.delegate_fallback_key.is_some(), consent);
        assert_eq!(request.meta.idempotency_key.is_some(), !consent);
        if let Some(key) = key {
            assert_eq!(request.meta.idempotency_key.as_deref(), Some(key));
        }
        let turn = TurnId::new();
        let queue_position = 2;
        fake.respond(
            request.id,
            ResponseBody::TurnQueued {
                turn,
                queue_position,
            },
        )
        .await;
        assert_eq!(
            call.await.unwrap().unwrap(),
            crate::TurnSubmission::Queued {
                turn,
                queue_position,
            }
        );
    }
}

#[tokio::test]
async fn fallback_key_bounds_are_the_same_for_both_peers() {
    use fleet_core::{TurnId, event::TurnInput};
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::{
        MAX_IDEMPOTENCY_KEY_LEN, RequestMeta, SendOptions, SendTurnIfBusy,
    };

    for aware in [false, true] {
        let mut script = Script::default();
        if !aware {
            script
                .manifest
                .features
                .retain(|feature| feature != fleet_protocol::handshake::feature::HELD_TURN_REPLIES);
        }
        let (client, mut fake) =
            pair_with_options(script, &ConnectOptions::default().held_turn_replies()).await;
        for (primary, key, valid) in [
            (None, String::new(), false),
            (None, "x".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1), false),
            (None, "x".repeat(MAX_IDEMPOTENCY_KEY_LEN), true),
            (Some("caller-key"), String::new(), false),
            (
                Some("caller-key"),
                "x".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1),
                false,
            ),
            (
                Some("caller-key"),
                "x".repeat(MAX_IDEMPOTENCY_KEY_LEN),
                true,
            ),
        ] {
            let turn = TurnId::new();
            let mut send = std::pin::pin!(client.request_with(
                RequestMeta {
                    hold_if_busy: true,
                    delegate_fallback_key: Some(key.into()),
                    idempotency_key: primary.map(Into::into),
                    ..RequestMeta::default()
                },
                RequestBody::SendTurn {
                    session: SessionId::new(),
                    input: TurnInput::text("go"),
                    options: SendOptions::default(),
                    if_busy: SendTurnIfBusy::default(),
                    source_label: None
                },
            ));
            let result = tokio::select! {
                result = &mut send => result,
                request = fake.request() => {
                    assert!(valid, "invalid fallback reached the peer: {:?}", request.meta);
                    if let Some(primary) = primary {
                        assert_eq!(request.meta.idempotency_key.as_deref(), Some(primary));
                    }
                    fake.respond(request.id, ResponseBody::TurnStarted { turn }).await;
                    send.await
                }
            };
            assert_eq!(result.is_ok(), valid, "{result:?}");
            if let Err(ClientError::Daemon(error)) = result {
                assert_eq!(error.code, ErrorCode::InvalidRequest);
            }
        }
    }
}
