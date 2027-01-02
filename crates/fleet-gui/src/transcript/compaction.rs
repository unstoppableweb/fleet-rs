//! GUI projection of existing compaction notices; no daemon or wire changes.

use fleet_client::SubscriptionItem;
use fleet_core::event::{CompactTrigger, EventKind, Item, ItemBody, Notice, Severity};
use fleet_core::{ItemId, SessionEvent, SessionId, Timestamp};
use fleet_protocol::{EventBody, EventEnvelope};

use super::text::hash_of;

pub(crate) fn is_notice(notice: &Notice) -> bool {
    matches!(
        notice.code.as_str(),
        "compact_boundary" | "context_compacted" | "acp_compaction" | "compaction_observed"
    )
}

/// Codex's second report of a compaction. It always comes after the stored
/// item (`compaction_observed`), which has the row. Only Codex sends this code
/// with an unknown trigger.
pub(crate) fn is_repeat(notice: &Notice) -> bool {
    notice.code == "context_compacted"
        && notice.compaction.map(|c| c.trigger) == Some(CompactTrigger::Unknown)
}

/// The observation time carried by a projected marker's `UUIDv7`.
pub(crate) fn recorded_at(id: ItemId) -> Option<Timestamp> {
    let (seconds, nanos) = id.as_uuid().get_timestamp()?.to_unix();
    let millis = seconds
        .checked_mul(1_000)?
        .checked_add(u64::from(nanos) / 1_000_000)?;
    i64::try_from(millis).ok().map(Timestamp)
}

/// Stable identity on journal replay, with the original observation time.
fn marker_id(event: &SessionEvent, epoch: u64) -> ItemId {
    let mut bytes = [0; 16];
    bytes[..8]
        .copy_from_slice(&hash_of(&("compaction", epoch, event.session, event.seq)).to_be_bytes());
    bytes[8..].copy_from_slice(
        &hash_of(&("compaction-tail", epoch, event.session, event.seq)).to_be_bytes(),
    );
    let millis = u64::try_from(event.at.as_millis())
        .ok()
        .filter(|at| *at < (1 << 48));
    if let Some(millis) = millis {
        bytes[..6].copy_from_slice(&millis.to_be_bytes()[2..]);
    }
    // UUIDv7 keeps the event time in the local item without inventing a new
    // protocol field. Invalid/undated input gets a v4-shaped id and no clock.
    bytes[6] = (bytes[6] & 0x0f) | if millis.is_some() { 0x70 } else { 0x40 };
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    ItemId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

pub(super) fn project(delivery: &SubscriptionItem, session: SessionId) -> Option<SubscriptionItem> {
    let SubscriptionItem::Event(envelope) = delivery else {
        return None;
    };
    let EventBody::Session { project, event } = &envelope.body else {
        return None;
    };
    let EventKind::Notice { notice } = &event.kind else {
        return None;
    };
    if event.session != session || notice.severity == Severity::Debug || !is_notice(notice) {
        return None;
    }
    let item = Item {
        id: marker_id(event, envelope.cursor.epoch.0),
        turn: None,
        parent: None,
        native_id: None,
        order: Some(event.seq),
        body: ItemBody::Notice(notice.clone()),
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    Some(SubscriptionItem::Event(EventEnvelope {
        sub: envelope.sub,
        cursor: envelope.cursor,
        body: EventBody::Session {
            project: *project,
            event: SessionEvent {
                session,
                // This is a local view operation, never sent over the wire.
                // INFO notices are absent from the server snapshot, so its
                // item-upsert floor must not suppress an observed compaction.
                seq: u64::MAX,
                at: event.at,
                kind: EventKind::ItemUpserted { item },
            },
        },
    }))
}
