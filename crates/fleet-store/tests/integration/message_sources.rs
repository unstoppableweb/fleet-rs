#![allow(clippy::unwrap_used, reason = "store contract fixtures")]
//! Message sources and Focus Mode in the store: additive, with no SQL
//! migration.
//!
//! - A send record (`turn_inputs.data`) keeps its source, and a record an
//!   older daemon wrote (no source key) still reads, with no source. An older daemon reads a new
//!   record too: named-field `MessagePack` lets it skip the field.
//! - An item keeps the source it was written with; the source of a stored record comes first.
//! - `Session.focus` lives in the session row's JSON.

use fleet_core::handoff::{InputOrigin, SentInput, SentKind, SentPart};
use fleet_core::source::{MessageSource, SentSource};
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_store::{Store, StoreConfig, WriteCmd, codec, items, sessions};

use crate::common::{db_path, message_item, open, session};

/// A send record as an older daemon reads it: the same fields without
/// `source`.
#[derive(serde::Deserialize)]
struct OlderSentInput {
    echo: ItemId,
    parts: Vec<serde::de::IgnoredAny>,
}

/// A send record as fleet wrote it before it kept sources: exactly the
/// fields of the `turn_inputs` record of migration 0022.
#[derive(serde::Serialize)]
struct PreChangeSentInput {
    turn: TurnId,
    echo: ItemId,
    parts: Vec<SentPart>,
}

fn record(echo: ItemId, source: Option<SentSource>) -> SentInput {
    SentInput {
        turn: TurnId::new(),
        echo,
        parts: vec![SentPart {
            origin: InputOrigin::Person,
            kind: SentKind::Text,
            text: Some("hello".into()),
        }],
        source,
    }
}

/// The send records of `session`, oldest first.
async fn records(store: &Store, session: SessionId) -> Vec<SentInput> {
    store
        .read(move |c| {
            let mut out = Vec::new();
            let limits = items::WalkLimits {
                budget: u64::MAX,
                max_stored: u64::MAX,
                max_decoded: u64::MAX,
                max_rows: u64::MAX,
            };
            items::walk(c, session, (0, items::Pos::END), false, limits, |_, row| {
                if let items::Row::Input { input: Some(i), .. } = row {
                    out.push(i);
                }
                true
            })?;
            Ok(out)
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn send_records_keep_their_source_and_old_records_still_read() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let from = SessionId::new();
    let sources = [
        None,
        Some(SentSource::of(MessageSource::Gui)),
        Some(SentSource {
            source: MessageSource::Cli { session: None },
            label: Some("fleet board".into()),
        }),
        Some(SentSource::of(MessageSource::Agent { from: Some(from) })),
    ];
    for (n, source) in sources.iter().enumerate() {
        store
            .write(WriteCmd::RecordInput {
                session: s.id,
                after_seq: 0,
                n: n as u64,
                input: record(ItemId::new(), source.clone()),
            })
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    let read: Vec<_> = records(&store, s.id)
        .await
        .into_iter()
        .map(|r| r.source)
        .collect();
    assert_eq!(read, sources);

    // An older daemon's view of the row: the same fields without `source`.
    let echo = ItemId::new();
    let new_row = codec::encode(&record(echo, sources[2].clone())).unwrap();
    let older: OlderSentInput = codec::decode(&new_row).unwrap();
    assert_eq!((older.echo, older.parts.len()), (echo, 1));
}

/// A row an older daemon wrote (no `source` key) reads through the store
/// walk with no source and its parts unchanged, and its item reads with the
/// source of its first block's origin, even a report put in front.
#[tokio::test]
async fn a_send_record_from_before_sources_reads_with_none() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    {
        let store = open(&dir);
        store
            .write(WriteCmd::UpsertSession(s.clone()))
            .await
            .unwrap();
        store.close().await.unwrap();
    }
    let mut old = record(ItemId::new(), None);
    old.parts.insert(
        0,
        SentPart {
            origin: InputOrigin::Report,
            kind: SentKind::Text,
            text: None,
        },
    );
    let data = codec::encode(&PreChangeSentInput {
        turn: old.turn,
        echo: old.echo,
        parts: old.parts.clone(),
    })
    .unwrap();
    rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .execute(
            "INSERT INTO turn_inputs (session_id, after_seq, n, turn_id, echo_id, data) \
             VALUES (?1, 0, 0, ?2, ?3, ?4)",
            rusqlite::params![
                s.id.as_bytes(),
                old.turn.as_bytes(),
                old.echo.as_bytes(),
                data
            ],
        )
        .unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    assert_eq!(records(&store, s.id).await, [old.clone()]);
    let mut item = message_item("a report, then the person's words");
    item.id = old.echo;
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item,
        })
        .await
        .unwrap();
    store.flush().await.unwrap();
    let (sid, id) = (s.id, old.echo);
    let row = store
        .read(move |c| items::get(c, sid, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.item.source,
        Some(SentSource::of(MessageSource::Delegate { child: None }))
    );
}

#[tokio::test]
async fn an_item_keeps_its_source_until_a_record_has_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let mut item = message_item("from the board");
    item.source = Some(SentSource {
        source: MessageSource::Cli { session: None },
        label: Some("fleet board".into()),
    });
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: item.clone(),
        })
        .await
        .unwrap();
    store.flush().await.unwrap();
    let (sid, id) = (s.id, item.id);
    let row = store
        .read(move |c| items::get(c, sid, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.item.source, item.source);
    assert_eq!(row.item.body, item.body);
}

#[tokio::test]
async fn focus_mode_is_kept_on_the_session_row() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut s = session();
    let sid = s.id;
    let read = |store: &Store| {
        let store = store.clone();
        async move {
            store
                .read(move |c| sessions::get(c, sid))
                .await
                .unwrap()
                .unwrap()
        }
    };
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    assert!(!read(&store).await.focus, "off by default");
    s.focus = true;
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    store.flush().await.unwrap();
    assert!(read(&store).await.focus);
    // Off is not written at all: a row with Focus Mode off reads the same
    // to an older daemon as before the field existed.
    s.focus = false;
    assert!(serde_json::to_value(&s).unwrap().get("focus").is_none());
}
