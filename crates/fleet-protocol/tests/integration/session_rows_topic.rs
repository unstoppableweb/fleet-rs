//! `Topics.session_rows`: the rows-only session topic (Phase 04).

use fleet_protocol::{Codec, EventBody, Frame, SubscriptionFilter, Topics};
use serde::Serialize;

#[derive(Serialize)]
struct LegacyTopics {
    sessions: bool,
    projects: bool,
    worktrees: bool,
}

#[test]
fn legacy_topics_keep_their_wire_shape_and_rows_stay_off() {
    for topics in [Topics::ALL, Topics::NONE, Topics::default()] {
        let legacy = LegacyTopics {
            sessions: topics.sessions,
            projects: topics.projects,
            worktrees: topics.worktrees,
        };
        assert!(!topics.session_rows);
        for codec in [Codec::Json, Codec::MessagePack] {
            let old = Frame::encode_message(codec, &legacy).unwrap();
            let current = Frame::encode_message(codec, &topics).unwrap();
            assert_eq!(current.payload, old.payload, "{codec:?}");
            let decoded: Topics = old.decode_message().unwrap();
            assert_eq!(decoded, topics, "{codec:?}");
            assert!(!decoded.session_rows);
        }
    }
    assert_eq!(
        serde_json::to_string(&Topics::ALL).unwrap(),
        r#"{"sessions":true,"projects":true,"worktrees":true}"#
    );
    for wire in ["{}", r#"{"topics":{}}"#, r#"{"topics":{"sessions":false}}"#] {
        let filter: SubscriptionFilter = serde_json::from_str(wire).unwrap();
        assert!(!filter.topics.session_rows, "{wire}");
    }
}

#[test]
fn rows_opt_in_has_an_additive_wire_shape() {
    let topics = Topics {
        session_rows: true,
        ..Topics::NONE
    };
    assert_eq!(
        serde_json::to_string(&topics).unwrap(),
        r#"{"sessions":false,"projects":false,"worktrees":false,"session_rows":true}"#
    );
    for codec in [Codec::Json, Codec::MessagePack] {
        let frame = Frame::encode_message(codec, &topics).unwrap();
        assert_eq!(frame.decode_message::<Topics>().unwrap(), topics);
    }
}

#[test]
fn row_scope_uses_the_existing_project_or_session_rule() {
    let row = crate::common::session();
    let body = EventBody::SessionUpserted(row.clone());
    let rows = SubscriptionFilter {
        topics: Topics {
            session_rows: true,
            ..Topics::NONE
        },
        ..SubscriptionFilter::default()
    };
    assert!(rows.matches(&body));
    let other_project = fleet_core::ProjectId::new();
    let other_session = fleet_core::SessionId::new();
    for (projects, sessions, expected) in [
        (vec![row.project_id.unwrap()], vec![], true),
        (vec![other_project], vec![], false),
        (vec![], vec![row.id], true),
        (vec![], vec![other_session], false),
        (vec![other_project], vec![row.id], true),
        (vec![row.project_id.unwrap()], vec![other_session], true),
        (vec![other_project], vec![other_session], false),
    ] {
        let mut filter = SubscriptionFilter {
            projects,
            sessions,
            ..rows.clone()
        };
        filter.normalize();
        assert_eq!(filter.matches(&body), expected, "{filter:?}");
    }
    // These options must not turn rows into session events or delta streams.
    let filter = SubscriptionFilter {
        sessions: vec![row.id],
        include_commands: true,
        include_deltas: true,
        ..rows
    };
    for body in crate::common::all_events() {
        if !matches!(
            body,
            EventBody::SessionUpserted(_) | EventBody::SnapshotRequired { .. }
        ) {
            assert!(
                !filter.matches(&body),
                "unexpected row-topic event: {body:?}"
            );
        }
    }
    assert!(!filter.matches_delta(row.id, row.project_id));
    assert!(!filter.wants_commands(row.id));
}
