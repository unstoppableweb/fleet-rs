//! Where a user message came from (ARCHITECTURE §3, "Message sources").
//!
//! The daemon sets a [`SentSource`] on each input it sends, from the caller
//! it verified (its `Caller` and the connection's `ClientKind`), never from a
//! client's own words. It keeps the source in the send record
//! ([`SentInput::source`](crate::handoff::SentInput::source)) and fills it on
//! the harness's user item for that input ([`Item::source`](crate::event::Item::source)),
//! so a client can say "Sent from …" above a message that did not come from
//! the desktop app's composer.
//!
//! # Compatibility
//!
//! Additive: absent on records and items from before it existed, and on user
//! items fleet did not send. [`MessageSource`] decodes a kind this build does
//! not know as [`MessageSource::Unknown`].

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::ids::SessionId;

/// Longest [`SentSource::label`], in characters.
pub const MAX_LABEL_CHARS: usize = 40;

/// The kind of sender of one input, as the daemon verified it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "via", rename_all = "snake_case")]
pub enum MessageSource {
    /// The desktop app's composer.
    Gui,
    /// The `fleet` command line (`fleet session send`).
    Cli {
        /// The agent session that ran the command, when an agent did.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<SessionId>,
    },
    /// The management MCP (`fleet serve mcp`, stdio or HTTP).
    Mcp {
        /// The agent session that made the call, when an agent did.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<SessionId>,
    },
    /// Remote Control.
    Remote,
    /// A scheduled send that came due.
    Scheduled {
        /// The verified person scheduled it (otherwise an agent or fleet
        /// did, or the send is from before fleet recorded it).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        by_person: bool,
        /// The interface the person scheduled it from, only with `by_person`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<crate::scheduled::ScheduledClient>,
    },
    /// Another session's `fleet_send_message` (peer mail), or a send from
    /// an agent that did not come through the CLI or the MCP.
    Agent {
        /// The sending session. `None` in two cases: an agent caller that
        /// fleet attributes to no session (a pooled harness process with no
        /// session proof), and a send record from before fleet kept sources.
        /// So `None` does not prove that a record is old.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<SessionId>,
    },
    /// The delegating session: a delegate's task or a follow-up
    /// (`fleet_delegate`, `fleet_delegate_message`).
    Parent {
        /// The delegating session. `None` only for a send record from before
        /// fleet kept sources.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<SessionId>,
    },
    /// A delegate's completion report.
    Delegate {
        /// The delegate. `None` in two cases: one turn that carries reports
        /// from several delegates, and a send record from before fleet kept
        /// sources. So `None` does not prove that a record is old.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        child: Option<SessionId>,
    },
    /// Text fleet wrote itself (a restart continuation, the approved-plan
    /// prompt, a handoff's context).
    Fleet,
    /// A kind this build does not know.
    #[serde(other)]
    Unknown,
}

/// The source of one input: its verified kind and an optional display label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentSource {
    /// The verified kind of sender.
    #[serde(flatten)]
    pub source: MessageSource,
    /// A short name a person-side client gave itself (for example
    /// `fleet board`, from `fleet session send --source`). Display text
    /// only: nothing in the daemon or a client may decide anything from it.
    /// Always passed through [`clean_label`] before it is stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<CompactString>,
}

impl SentSource {
    /// A source with no label.
    #[must_use]
    pub const fn of(source: MessageSource) -> Self {
        Self {
            source,
            label: None,
        }
    }

    /// The best source for a send record from before fleet kept sources,
    /// from the origin of its first block. Such a record names no session.
    /// A person's words (or answers) have no known interface: `None`, so no
    /// "Sent from" header rather than a wrong one.
    #[must_use]
    pub const fn from_legacy_origin(origin: crate::handoff::InputOrigin) -> Option<Self> {
        use crate::handoff::InputOrigin;
        let source = match origin {
            InputOrigin::Person | InputOrigin::Answer => return None,
            InputOrigin::Requester => MessageSource::Parent { from: None },
            InputOrigin::Report => MessageSource::Delegate { child: None },
            InputOrigin::Mail => MessageSource::Agent { from: None },
            InputOrigin::Fleet => MessageSource::Fleet,
        };
        Some(Self::of(source))
    }

    /// [`Self::from_legacy_origin`] of the sender's own first block in a new
    /// send: the first block that is neither held mail or a report the
    /// broker put in front nor fleet's text (a handoff context put in
    /// front); else the first that is not mail or a report (fleet's own
    /// words); else the first block.
    #[must_use]
    pub fn from_legacy_origins(origins: &[crate::handoff::InputOrigin]) -> Option<Self> {
        use crate::handoff::InputOrigin::{Fleet, Mail, Report};
        let own = origins
            .iter()
            .find(|o| !matches!(o, Mail | Report | Fleet))
            .or_else(|| origins.iter().find(|o| !matches!(o, Mail | Report)))
            .or_else(|| origins.first())?;
        Self::from_legacy_origin(*own)
    }
}

/// `raw` made safe to show as a one-line label: whitespace runs (line breaks,
/// tabs and line or paragraph separators included) folded to one space,
/// other control characters and Unicode bidi controls removed, trimmed, and
/// cut to [`MAX_LABEL_CHARS`] characters. `None` when nothing is left.
#[must_use]
pub fn clean_label(raw: &str) -> Option<CompactString> {
    let out = clean_label_with_limit(raw, MAX_LABEL_CHARS);
    (!out.is_empty()).then_some(out)
}

#[must_use]
pub fn clean_label_with_limit(raw: &str, limit: usize) -> CompactString {
    let mut out = CompactString::default();
    let mut chars = 0;
    let mut space = false;
    for c in raw.chars() {
        // First: a line break is a word gap, not a character to drop.
        if c.is_whitespace() {
            space = !out.is_empty();
            continue;
        }
        if c.is_control() || is_hidden_format(c) {
            continue;
        }
        let extra = usize::from(space);
        if chars + extra + 1 > limit {
            break;
        }
        if space {
            out.push(' ');
            space = false;
        }
        out.push(c);
        chars += extra + 1;
    }
    out
}

/// The Unicode bidi marks, embeddings, overrides and isolates: characters
/// that are neither control characters nor whitespace but can reorder the
/// text around a label.
pub const fn is_hidden_format(c: char) -> bool {
    matches!(
        c,
        '\u{061C}' | '\u{200E}' | '\u{200F}' // bidi marks
            | '\u{202A}'..='\u{202E}' // embeddings and overrides
            | '\u{2066}'..='\u{2069}' // isolates
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_lose_breaks_bidi_controls_and_length() {
        assert_eq!(
            clean_label("  fleet\n board\r\t ").as_deref(),
            Some("fleet board")
        );
        assert_eq!(
            clean_label("a\u{202E}b\u{2066}c\u{2028}d\u{200F}").as_deref(),
            Some("abc d")
        );
        assert_eq!(
            clean_label(" fleet\nboard ").as_deref(),
            Some("fleet board")
        );
        assert_eq!(clean_label("a\u{7}b").as_deref(), Some("ab"));
        assert_eq!(clean_label("\n\u{202E} \t"), None);
        let long = clean_label(&"é".repeat(60)).unwrap();
        assert_eq!(long.chars().count(), MAX_LABEL_CHARS);
    }

    /// The wire and store shape: `via` tags the kind beside the label, and a
    /// kind from a newer peer decodes as `Unknown` instead of failing.
    #[test]
    fn sources_keep_their_shape_and_tolerate_new_kinds() {
        let from = SessionId::new();
        let source = SentSource::of(MessageSource::Agent { from: Some(from) });
        let json = serde_json::to_value(&source).unwrap();
        assert_eq!(json, serde_json::json!({"via": "agent", "from": from}));
        let labelled = SentSource {
            source: MessageSource::Cli { session: None },
            label: Some("fleet board".into()),
        };
        assert_eq!(
            serde_json::to_value(&labelled).unwrap(),
            serde_json::json!({"via": "cli", "label": "fleet board"})
        );
        let newer: SentSource =
            serde_json::from_value(serde_json::json!({"via": "pager", "level": 3})).unwrap();
        assert_eq!(newer.source, MessageSource::Unknown);
        // An old send record names no sender: the kind still decodes.
        for (kind, old) in [
            ("agent", MessageSource::Agent { from: None }),
            ("parent", MessageSource::Parent { from: None }),
            ("delegate", MessageSource::Delegate { child: None }),
            (
                "scheduled",
                MessageSource::Scheduled {
                    by_person: false,
                    client: None,
                },
            ),
        ] {
            let bare = serde_json::json!({ "via": kind });
            assert_eq!(serde_json::to_value(SentSource::of(old)).unwrap(), bare);
            let read: SentSource = serde_json::from_value(bare).unwrap();
            assert_eq!(read.source, old);
        }
        let by_person = SentSource::of(MessageSource::Scheduled {
            by_person: true,
            client: Some(crate::scheduled::ScheduledClient::Gui),
        });
        assert_eq!(
            serde_json::to_value(&by_person).unwrap(),
            serde_json::json!({"via": "scheduled", "by_person": true, "client": "gui"})
        );
        for source in [labelled, source, by_person] {
            let packed = rmp_serde::to_vec_named(&source).unwrap();
            assert_eq!(
                rmp_serde::from_slice::<SentSource>(&packed).unwrap(),
                source
            );
        }
    }
}
