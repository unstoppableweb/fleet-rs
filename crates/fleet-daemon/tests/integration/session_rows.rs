//! The rows-only session topic, `Topics.session_rows` (Phase 04).

#![expect(
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::{EventKind, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, SessionState};
use fleet_daemon::bus::{Delivery, Journaled, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::{CreateSession, EventBody, SubscriptionFilter, Topics};
use futures::FutureExt as _;

const WAIT: Duration = Duration::from_secs(20);

fn filter(topics: Topics) -> SubscriptionFilter {
    SubscriptionFilter {
        topics,
        ..SubscriptionFilter::default()
    }
}

async fn next(sub: &mut Subscription) -> Journaled {
    match tokio::time::timeout(WAIT, sub.next())
        .await
        .expect("subscription made progress")
        .expect("bus stayed open")
    {
        Delivery::Event(event) => event,
        other => panic!("unexpected delivery: {other:?}"),
    }
}

async fn through_hidden(sub: &mut Subscription, session: SessionId) -> Vec<Journaled> {
    let mut events = Vec::new();
    loop {
        let event = next(sub).await;
        let hidden = matches!(
            &*event.body,
            EventBody::SessionUpserted(row) if row.id == session && row.hidden
        );
        events.push(event);
        if hidden {
            return events;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_follow_turns_and_hidden_tabs_without_session_events() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
            chunks: 2,
            interval: Duration::from_millis(1),
            ..FakeConfig::default()
        }))),
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    let bus = kernel.bus();
    let rows_filter = SubscriptionFilter {
        // An item-stream option must not enable deltas on the row topic.
        include_deltas: true,
        topics: Topics {
            session_rows: true,
            ..Topics::NONE
        },
        ..SubscriptionFilter::default()
    };
    let mut rows = bus.subscribe(rows_filter.clone(), None).unwrap();
    let sessions_topic = Topics {
        sessions: true,
        ..Topics::NONE
    };
    let mut sessions = bus.subscribe(filter(sessions_topic), None).unwrap();
    let mut both = bus
        .subscribe(
            filter(Topics {
                session_rows: true,
                ..sessions_topic
            }),
            None,
        )
        .unwrap();

    // Neither subscription names session IDs. Both sessions must reach it.
    for _ in 0..2 {
        let after = bus.head();
        let session = kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    harness: HarnessRef::new(HarnessKind::Fake),
                    worktree: None,
                    cwd: Some(cwd.path().to_owned()),
                    model: None,
                    reasoning_effort: None,
                    speed: None,
                    permission_mode: None,
                    endpoint: None,
                    title: None,
                    no_endpoint: false,
                    disable_native_subagents: None,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    mcp_servers: None,
                    initial_prompt: None,
                },
            )
            .await
            .expect("create session");
        let turn = kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                session.id,
                TurnInput::text("!background shell checking"),
            )
            .await
            .expect("send turn");
        let mut row_events = Vec::new();
        let mut running = false;
        let mut background = false;
        loop {
            let event = next(&mut rows).await;
            let EventBody::SessionUpserted(row) = &*event.body else {
                panic!("rows-only subscriber received {:?}", event.body);
            };
            assert_eq!(row.id, session.id);
            running |= matches!(row.state, SessionState::Running { turn: id } if id == turn);
            background |= !row.background.is_empty();
            let ended = matches!(row.state, SessionState::Idle)
                && row.last_turn.as_ref().is_some_and(|last| last.turn == turn);
            row_events.push(event);
            if ended {
                break;
            }
        }
        assert!(running, "rows include the running turn");
        assert!(background, "rows include background work");
        kernel
            .sessions
            .update(session.id, None, Some(true), None)
            .await
            .expect("hide the session after its turn");
        row_events.extend(through_hidden(&mut rows, session.id).await);
        assert!(row_events.iter().all(|event| matches!(
            &*event.body,
            EventBody::SessionUpserted(row) if row.id == session.id
        )));

        let session_events = through_hidden(&mut sessions, session.id).await;
        for wanted in ["start", "end", "item"] {
            assert!(
                session_events.iter().any(|event| matches!(
                    &*event.body,
                    EventBody::Session { event, .. } if match &event.kind {
                        EventKind::TurnStarted { turn: id, .. } => wanted == "start" && *id == turn,
                        EventKind::TurnEnded { turn: id, .. } => wanted == "end" && *id == turn,
                        EventKind::ItemUpserted { .. } => wanted == "item",
                        _ => false,
                    }
                )),
                "plain sessions subscriber still receives {wanted}"
            );
        }
        let both_events = through_hidden(&mut both, session.id).await;
        assert_eq!(
            both_events
                .iter()
                .map(|event| event.cursor)
                .collect::<Vec<_>>(),
            session_events
                .iter()
                .map(|event| event.cursor)
                .collect::<Vec<_>>(),
            "the topic union has no duplicates"
        );
        let mut replay = bus.subscribe(rows_filter.clone(), Some(after)).unwrap();
        let replayed = through_hidden(&mut replay, session.id).await;
        assert_eq!(
            replayed
                .iter()
                .map(|event| event.cursor)
                .collect::<Vec<_>>(),
            row_events
                .iter()
                .map(|event| event.cursor)
                .collect::<Vec<_>>(),
            "replay applies the same row filter as live delivery"
        );
        assert!(
            rows.next().now_or_never().is_none(),
            "no items or deltas remain"
        );
        assert!(both.next().now_or_never().is_none(), "no duplicate remains");
    }
    kernel.shutdown().await;
}
