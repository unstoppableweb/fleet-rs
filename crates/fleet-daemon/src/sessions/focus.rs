//! Focus Mode: the note fleet adds at the end of an input while the session
//! is in Focus Mode, and its removal from the harness's echo of that input.

use std::collections::HashMap;

use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
use fleet_core::model::{HarnessKind, Session};
use fleet_core::{ItemId, TurnId};

use crate::ServiceError;

/// The tool the agent uses for what the person must see in Focus Mode.
pub const TOOL: &str = "fleet_send_focused_response";

/// The note fleet adds, as one last text block, to every input it sends a
/// session in Focus Mode. It never enters the send record.
pub const NOTE: &str = "<fleet-focus>Focus Mode is on: the person sees only fleet_send_focused_response. Use it for anything that needs their attention and for replies they asked for.</fleet-focus>";

pub(crate) fn unavailable(
    row: &Session,
    delegation: bool,
    has_tool: impl FnOnce() -> bool,
) -> Option<&'static str> {
    if !delegation {
        return Some(
            "Focus Mode is not available: fleet tools are off on this daemon \
             ([daemon] delegation = false)",
        );
    }
    if old_codex_thread(row) {
        return Some(
            "Focus Mode is not available: this Codex thread started before focused \
             responses existed; start a new session to use Focus Mode",
        );
    }
    (!has_tool()).then_some(
        "Focus Mode is not available: this session's agent gets no fleet \
         tools, so it cannot send focused responses",
    )
}

pub(crate) fn unsupported(reason: &str) -> ServiceError {
    ServiceError::unsupported(reason)
        .with_unsupported_feature(fleet_protocol::handshake::feature::SESSION_FOCUS)
}

/// A started Codex thread that recorded no dynamic fleet tools at its start
/// (it started without them, or before fleet recorded them): it reaches the
/// fleet tools only through the HTTP route.
pub(crate) fn codex_route_only(row: &Session) -> bool {
    row.harness.kind == HarnessKind::Codex
        && row.native.id.is_some()
        && row
            .native
            .extra
            .get("dynamic_tools")
            .and_then(serde_json::Value::as_array)
            .is_none_or(Vec::is_empty)
}

/// A Codex thread that recorded its dynamic fleet tools when it started, and
/// whose set lacks [`TOOL`]: it started before focused responses existed.
/// Its tools are fixed at its start, and such a thread gets no HTTP route.
pub(crate) fn old_codex_thread(row: &Session) -> bool {
    row.harness.kind == HarnessKind::Codex
        && row
            .native
            .extra
            .get("dynamic_tools")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|names| !names.iter().any(|name| name.as_str() == Some(TOOL)))
}

const MAX_ORIGINAL_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
struct Original {
    blocks: Vec<ContentBlock>,
    bytes: usize,
    start_turn: Option<TurnId>,
    proved_turn: Option<TurnId>,
}

#[derive(Debug, Default)]
pub(super) struct Originals {
    // shortcut: originals are in memory only (1 MiB cap); a restart, a cap miss,
    // a handoff or a fork shows the note; upgrade if people see it often.
    entries: HashMap<ItemId, Original>,
    bytes: usize,
}

impl Originals {
    pub(super) fn remember(
        &mut self,
        echo: ItemId,
        start_turn: Option<TurnId>,
        blocks: &[ContentBlock],
    ) {
        self.forget(echo);
        let bytes = std::mem::size_of::<(ItemId, Original)>()
            + std::mem::size_of_val(blocks)
            + blocks
                .iter()
                .map(|block| match block {
                    ContentBlock::Text { text } => text.len(),
                    ContentBlock::Image { mime, blob } => mime.len() + blob.len(),
                    ContentBlock::Resource { uri, attachment } => {
                        uri.len()
                            + attachment.as_deref().map_or(0, |file| {
                                std::mem::size_of_val(file) + file.name.len() + file.mime.len()
                            })
                    }
                })
                .sum::<usize>();
        if self.bytes + bytes <= MAX_ORIGINAL_BYTES {
            self.entries.insert(
                echo,
                Original {
                    blocks: blocks.to_vec(),
                    bytes,
                    start_turn,
                    proved_turn: None,
                },
            );
            self.bytes += bytes;
        }
    }

    pub(super) fn contains(&self, echo: ItemId) -> bool {
        self.entries.contains_key(&echo)
    }

    fn take(&mut self, echo: ItemId) -> Option<Original> {
        let original = self.entries.remove(&echo)?;
        self.bytes -= original.bytes;
        Some(original)
    }

    pub(super) fn forget(&mut self, echo: ItemId) {
        self.take(echo);
    }

    pub(super) fn prove(&mut self, echo: ItemId, item: ItemId, turn: TurnId) {
        if let Some(mut original) = self.take(echo) {
            self.forget(item);
            original.proved_turn = Some(turn);
            self.bytes += original.bytes;
            self.entries.insert(item, original);
        }
    }

    pub(super) fn end_turn(&mut self, turn: TurnId) {
        self.entries.retain(|_, original| {
            if original.proved_turn == Some(turn) {
                self.bytes -= original.bytes;
                return false;
            }
            true
        });
    }

    /// Restores a user item by its proved identity. Returns true if it changed.
    pub(super) fn restore(&self, echo: ItemId, item: &mut Item) -> bool {
        if let ItemBody::Message {
            role: Role::User,
            content,
        } = &mut item.body
            && let Some(original) = self.entries.get(&echo)
            && *content != original.blocks
        {
            content.clone_from(&original.blocks);
            return true;
        }
        false
    }

    /// Codex sets a recovered user item's turn from the start's client id.
    pub(super) fn restore_gap(&self, item: &mut Item) {
        if self.contains(item.id) {
            self.restore(item.id, item);
        } else if let Some(turn) = item.turn
            && let Some((&echo, _)) = self
                .entries
                .iter()
                .find(|(_, original)| original.start_turn == Some(turn))
        {
            self.restore(echo, item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(t: &str) -> ContentBlock {
        ContentBlock::Text { text: t.into() }
    }

    fn user(id: ItemId, turn: Option<TurnId>, content: Vec<ContentBlock>) -> Item {
        Item {
            id,
            turn,
            native_id: Some("native".into()),
            parent: None,
            body: ItemBody::Message {
                role: Role::User,
                content,
            },
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    #[test]
    fn only_a_bound_item_restores_the_original() {
        let (turn, echo) = (TurnId::new(), ItemId::new());
        let steer = ItemId::new();
        let mut originals = Originals::default();
        originals.remember(steer, None, &[text("steer")]);
        originals.remember(echo, Some(turn), &[text("hello")]);
        let noted = vec![text("hello"), text(NOTE)];
        let restore = |id, turn| {
            let mut item = user(id, turn, noted.clone());
            originals.restore_gap(&mut item);
            item.body
        };
        let clean = user(echo, None, vec![text("hello")]).body;
        assert_eq!(restore(echo, None), clean, "bound by its id");
        assert_eq!(
            restore(ItemId::new(), Some(turn)),
            clean,
            "bound by the start's client id"
        );
        let unbound = user(echo, None, noted.clone()).body;
        for other in [None, Some(TurnId::new())] {
            assert_eq!(restore(ItemId::new(), other), unbound, "not bound: kept");
        }
    }
}
