//! What an input field does with its text when the answer to the message comes.

use fleet_core::SessionId;

/// Only an accepted text leaves the field: never for a refusal or an unknown outcome.
#[derive(Debug, PartialEq, Eq)]
pub enum FieldText {
    /// It stays where it is.
    Keep,
    /// The field still shows it: empty the field.
    Clear,
    /// The person is in another session now: remove the draft.
    DropDraft,
}

impl FieldText {
    /// `sent`: the session of the message. `shown`: the session of the field now.
    #[must_use]
    pub fn after(accepted: bool, sent: SessionId, shown: Option<SessionId>) -> Self {
        match (accepted, shown == Some(sent)) {
            (false, _) => Self::Keep,
            (true, true) => Self::Clear,
            (true, false) => Self::DropDraft,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_accepted_text_leaves_the_field() {
        let (sent, other) = (SessionId::new(), SessionId::new());
        for (accepted, shown, want) in [
            (true, Some(sent), FieldText::Clear),
            (true, Some(other), FieldText::DropDraft),
            (true, None, FieldText::DropDraft),
            (false, Some(sent), FieldText::Keep),
            (false, Some(other), FieldText::Keep),
        ] {
            assert_eq!(FieldText::after(accepted, sent, shown), want);
        }
    }
}
