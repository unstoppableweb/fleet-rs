//! A demo "session": serves a synthetic transcript and, when asked, streams a
//! reply into it exactly as a live daemon would (an upsert that announces the
//! item, text deltas, then the final upsert).

use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::{ContentBlock, Item, ItemBody};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};

use super::{Mailbox, Update, Wanted};
use crate::transcript::{TranscriptUpdate, sample};

/// Items in the synthetic history behind the tail.
const HISTORY: usize = 240;
/// Pause between delta batches.
const TICK: Duration = Duration::from_millis(60);
/// Words per delta batch.
const WORDS_PER_TICK: usize = 3;
/// Pages of older history the demo serves before it reaches "the start".
const OLDER_PAGES: usize = 3;

/// What the UI asked the demo session to do.
#[derive(Debug)]
pub(super) enum Msg {
    /// A user prompt: record it and stream an answer.
    Prompt(String),
}

/// An older page of the demo history; `next` is `None` on the last.
pub(super) fn older_page(before: &str) -> (Vec<Item>, Option<String>) {
    let page: usize = before
        .strip_prefix("older-")
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let next = (page + 1 < OLDER_PAGES).then(|| format!("older-{}", page + 1));
    (sample::bulk(100), next)
}

struct Reply {
    item: Item,
    words: Vec<String>,
    sent: usize,
}

fn text_item(mut item: Item, text: &str) -> Item {
    if let ItemBody::Message { content, .. } = &mut item.body {
        *content = vec![ContentBlock::Text {
            text: text.to_owned(),
        }];
    }
    item
}

/// Runs until aborted.
pub(super) async fn run(
    mailbox: Arc<Mailbox>,
    target: Wanted,
    running: bool,
    mut rx: mpsc::UnboundedReceiver<Msg>,
) {
    let id = target.session;
    let mut items = sample::bulk(HISTORY);
    items.extend(sample::showcase());
    items.extend(sample::focus_mode(None));
    let model = sample::model_for(id, items, Some("older-0".to_owned()));
    mailbox.push(Update::Transcript {
        session: id,
        serial: target.serial,
        update: TranscriptUpdate::Opened(Box::new(model)),
    });
    // The skills and commands a daemon would send with the snapshot, so the
    // demo's composer has a `/` menu.
    mailbox.push(Update::Transcript {
        session: id,
        serial: target.serial,
        update: TranscriptUpdate::Commands(Box::new(sample::commands(
            id,
            fleet_core::commands::CommandSyntax::Slash,
            true,
        ))),
    });

    let mut seq = 1u64;
    let mut reply: Option<Reply> = None;
    if running {
        reply = Some(start_reply(&mailbox, target, &mut seq));
    }
    let mut ticker = interval(TICK);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(Msg::Prompt(text)) => {
                    seq += 1;
                    let sent = sample::user_from(&text, fleet_core::source::MessageSource::Gui, None);
                    push(&mailbox, target, sample::upsert(id, seq, sent));
                    if reply.is_none() {
                        reply = Some(start_reply(&mailbox, target, &mut seq));
                    }
                }
                None => return,
            },
            _ = ticker.tick(), if reply.is_some() => {
                let Some(r) = reply.as_mut() else { continue };
                if r.sent < r.words.len() {
                    let end = (r.sent + WORDS_PER_TICK).min(r.words.len());
                    let chunk = r.words[r.sent..end].concat();
                    r.sent = end;
                    push(&mailbox, target, sample::delta(id, r.item.id, &chunk));
                } else if let Some(done) = reply.take() {
                    seq += 1;
                    let full = done.words.concat();
                    push(&mailbox, target, sample::upsert(id, seq, text_item(done.item, &full)));
                }
            }
        }
    }
}

fn start_reply(mailbox: &Mailbox, target: Wanted, seq: &mut u64) -> Reply {
    let item = sample::assistant("");
    *seq += 1;
    push(
        mailbox,
        target,
        sample::upsert(target.session, *seq, item.clone()),
    );
    // Words keep their trailing space so deltas concatenate to the text.
    let words = sample::ASSISTANT_REPLY
        .split_inclusive(' ')
        .map(str::to_owned)
        .collect();
    Reply {
        item,
        words,
        sent: 0,
    }
}

fn push(mailbox: &Mailbox, target: Wanted, item: fleet_client::SubscriptionItem) {
    mailbox.push(Update::Transcript {
        session: target.session,
        serial: target.serial,
        update: TranscriptUpdate::Items(vec![item]),
    });
}
