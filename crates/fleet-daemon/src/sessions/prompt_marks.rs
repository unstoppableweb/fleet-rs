//! Which unwritten user items are their turns' prompts.
//!
//! A turn's prompt is the user item that fleet's dispatched turn input
//! becomes: the actor knows it by the echo id it gives that input, or by the
//! item the harness reports for that echo. Its write names the turn in the
//! store, in the same transaction (`WriteCmd::UpsertTurnPrompt`). A mark stays
//! with its item until a write of that item succeeds, however many turns come
//! after, so a retried or a late write is still a prompt write.

use std::collections::HashMap;

use fleet_core::event::Item;
use fleet_core::{ItemId, TurnId};

/// The prompt marks of one session actor.
#[derive(Debug, Default)]
pub(super) struct PromptMarks {
    marks: HashMap<ItemId, TurnId>,
}

impl PromptMarks {
    /// Marks `item` as `turn`'s prompt.
    pub(super) fn mark(&mut self, turn: TurnId, item: ItemId) {
        self.marks.insert(item, turn);
    }

    /// The harness reported `item` as its own user item for the input sent
    /// with `echo`: the mark moves to it. Returns the turn, when `echo` was a
    /// prompt.
    pub(super) fn settled(&mut self, echo: ItemId, item: ItemId) -> Option<TurnId> {
        let turn = *self.marks.get(&echo)?;
        if item != echo {
            self.marks.remove(&echo);
            self.mark(turn, item);
        }
        Some(turn)
    }

    /// Whether `item` is the prompt of its turn.
    pub(super) fn is_prompt(&self, item: &Item) -> bool {
        item.turn
            .is_some_and(|turn| self.marks.get(&item.id) == Some(&turn))
    }

    /// The writes of `items` succeeded: their marks are done.
    pub(super) fn written<'a>(&mut self, items: impl IntoIterator<Item = &'a Item>) {
        for item in items {
            self.marks.remove(&item.id);
        }
    }

    /// Every mark, for work that writes items outside the actor (a
    /// compaction release).
    pub(super) fn all(&self) -> Vec<(TurnId, ItemId)> {
        self.marks
            .iter()
            .map(|(item, turn)| (*turn, *item))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{ContentBlock, ItemBody, Role};

    use super::*;

    fn user_item(id: ItemId, turn: TurnId) -> Item {
        Item {
            id,
            turn: Some(turn),
            body: ItemBody::Message {
                role: Role::User,
                content: vec![ContentBlock::Text {
                    text: "a prompt".into(),
                }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    /// Gate item 1: a prompt whose write failed stays a prompt however many
    /// turns come after it, so its retry still names its turn.
    #[test]
    fn a_mark_outlives_any_number_of_later_turns_until_its_write_succeeds() {
        let mut marks = PromptMarks::default();
        let (first_turn, first) = (TurnId::new(), ItemId::new());
        marks.mark(first_turn, first);
        for _ in 0..20 {
            marks.mark(TurnId::new(), ItemId::new());
        }
        let retried = user_item(first, first_turn);
        assert!(marks.is_prompt(&retried), "the retry lost its mark");
        marks.written([&retried]);
        assert!(!marks.is_prompt(&retried));
    }

    /// A steer (another item of the turn) is never a prompt, and a reported
    /// item takes over its echo's mark.
    #[test]
    fn only_the_inputs_item_is_the_prompt() {
        let mut marks = PromptMarks::default();
        let (turn, echo, reported) = (TurnId::new(), ItemId::new(), ItemId::new());
        marks.mark(turn, echo);
        assert!(!marks.is_prompt(&user_item(ItemId::new(), turn)));
        assert_eq!(marks.settled(echo, reported), Some(turn));
        assert!(marks.is_prompt(&user_item(reported, turn)));
        assert!(!marks.is_prompt(&user_item(echo, turn)));
        assert_eq!(marks.settled(ItemId::new(), ItemId::new()), None);
    }
}
