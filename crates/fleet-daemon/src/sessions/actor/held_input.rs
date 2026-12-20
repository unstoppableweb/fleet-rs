use std::collections::VecDeque;
use std::io::{Result as IoResult, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fleet_core::event::{Item, ItemBody, Notice, Provenance, Severity, TurnInput};
use fleet_core::model::{PermissionMode, SessionState};
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_harness::CloseMode;
use fleet_protocol::request::SendOptions;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{Actor, ClosePolicy, TurnAdditions};
use crate::ctx::OpenOrigin;
use crate::sessions::env::{Claim, Env};
use crate::sessions::settings::Applied;

const BYTES: u64 = 1024 * 1024;
const COUNT: u64 = 64;
const ONE_ENTRY: u64 = 1 << 32;

#[derive(Default)]
struct EncodedBytes(u64);

impl Write for EncodedBytes {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        self.0 += buf.len() as u64;
        if self.0 > BYTES {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

pub(super) struct Charge(Arc<AtomicU64>, u64);

impl Charge {
    fn reserve(pool: &Arc<AtomicU64>, input: &TurnInput) -> Option<Self> {
        let mut bytes = EncodedBytes::default();
        serde_json::to_writer(&mut bytes, input).ok()?;
        let charge = ONE_ENTRY + bytes.0;
        pool.try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            (used / ONE_ENTRY < COUNT && used % ONE_ENTRY + bytes.0 <= BYTES)
                .then_some(used + charge)
        })
        .ok()?;
        Some(Self(Arc::clone(pool), charge))
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

struct Entry {
    turn: TurnId,
    input: TurnInput,
    options: SendOptions,
    charge: Charge,
    applied: Applied,
}

pub(super) struct Queue {
    predecessor: TurnId,
    completed: Option<bool>,
    entries: VecDeque<Entry>,
}

#[derive(Clone)]
pub(in crate::sessions) struct Rollover(Arc<Mutex<Option<Box<Queue>>>>);

impl std::fmt::Debug for Rollover {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Rollover").finish_non_exhaustive()
    }
}

impl Rollover {
    pub(in crate::sessions) async fn report_unsent(&self, env: &Arc<Env>, id: SessionId) {
        let Some(queue) = self.0.lock().take() else {
            return;
        };
        for entry in &queue.entries {
            let turn = entry.turn;
            let notice = held_notice(
                "held_turn_not_sent",
                "Fleet could not reopen the agent. Fleet did not send the message.",
            );
            if let Err(error) = env.post_session_notice(id, notice, Some(turn)).await {
                tracing::warn!(session = %id, %turn, %error, "could not record unsent held turn");
            }
        }
    }
}

impl Queue {
    pub(super) fn waits_for(&self, turn: TurnId) -> bool {
        self.predecessor == turn && self.completed.is_none()
    }
}

impl Actor {
    pub(super) fn hold_input(
        &mut self,
        turn: TurnId,
        mut input: TurnInput,
        options: &SendOptions,
    ) -> bool {
        if let Some(settings) = self.live.handle.held_settings() {
            input.meta.set_held_settings(settings);
        }
        let applied = self.live.settings.lock().clone();
        let Some(predecessor) = self.hold_predecessor(&input) else {
            return false;
        };
        let Some(charge) = Charge::reserve(&self.env.held_input_pool, &input) else {
            return false;
        };
        self.held_input
            .get_or_insert_with(|| {
                Box::new(Queue {
                    predecessor,
                    completed: None,
                    entries: VecDeque::new(),
                })
            })
            .entries
            .push_back(Entry {
                turn,
                input,
                options: options.clone(),
                charge,
                applied,
            });
        true
    }

    pub(super) fn note_held_input_end(&mut self, turn: TurnId, completed: bool) {
        if let Some(queue) = &mut self.held_input
            && queue.waits_for(turn)
        {
            queue.completed.get_or_insert(completed);
        }
    }

    pub(super) fn held_input_end(&self) -> Option<bool> {
        self.held_input.as_ref()?.completed
    }

    pub(in crate::sessions) fn accept_rollover(&mut self, rollover: &Rollover) {
        self.held_input = rollover.0.lock().take();
    }

    pub(super) async fn reserve_rollover(
        &mut self,
        rollover: Rollover,
        managed_reaped: bool,
    ) -> Option<Claim> {
        if managed_reaped
            && self.failed.is_none()
            && !self.history_exit_proof_failed
            && !self.env.is_closing()
            && !self.harness_withdrawal_seen
            && self.live.handle.automatic_withdrawal().is_none()
            && !self.live.mode_edits_pending()
            && !self.live.process_held_below_floor()
            && self.state == SessionState::Parked
            && let Some(claim) = self.env.claim_rollover(&self.live, rollover.clone())
        {
            return Some(claim);
        }
        self.accept_rollover(&rollover);
        self.finish_held_input(false, None).await;
        None
    }

    fn can_rollover_held(&self) -> bool {
        if !self.live.handle.route_rollover_pending() || self.restart_blocker().is_some() {
            return false;
        }
        let row = self.live.row.lock();
        row.reopen_mode() == PermissionMode::FullAccess
            && self
                .env
                .check_harness_launch(&row.harness, OpenOrigin::Person)
                .is_ok()
    }

    pub(super) async fn start_held_input(&mut self, completed: bool) -> Option<Rollover> {
        if !completed || self.is_busy() || !self.can_receive_held_input(false) {
            self.finish_held_input(false, None).await;
            return None;
        }
        let mut queue = self.held_input.take()?;
        if self.can_rollover_held() {
            let (reply, _receiver) = oneshot::channel();
            self.close(CloseMode::Park, ClosePolicy::Rollover, reply, None, None)
                .await;
            if self.close_reply.is_some() {
                return Some(Rollover(Arc::new(Mutex::new(Some(queue)))));
            }
            self.held_input = Some(queue);
            self.finish_held_input(false, None).await;
            return None;
        }
        let entry = queue.entries.pop_front()?;
        let turn = entry.turn;
        queue.predecessor = turn;
        queue.completed = None;
        self.held_input = (!queue.entries.is_empty()).then_some(queue);
        self.held_start = Some((entry.charge, entry.applied));
        let usage = self.env.usage_mark(self.id);
        let result = self
            .send_turn(
                turn,
                entry.input,
                Provenance::Human,
                Some(&entry.options),
                (None, None, false, false, true, false, OpenOrigin::Person),
                (
                    None,
                    TurnAdditions::default(),
                    CancellationToken::new(),
                    false,
                ),
            )
            .await;
        if self.held_start.take().is_some() {
            self.finish_held_input(false, Some(turn)).await;
        } else if result.is_ok() || self.accepted_start == Some((turn, true)) {
            self.env.supersede_usage_resume(self.id, usage).await;
        } else {
            self.finish_held_input(false, None).await;
        }
        None
    }

    pub(super) async fn finish_held_input(&mut self, canceled: bool, first: Option<TurnId>) {
        let queue = self.held_input.take();
        if queue.is_none() && first.is_none() {
            return;
        }
        let rest = queue.into_iter().flat_map(|queue| queue.entries);
        let message = if canceled {
            "Fleet canceled the message before the next turn started."
        } else {
            "The next turn did not start. Fleet did not send the message."
        };
        for turn in first.into_iter().chain(rest.map(|entry| entry.turn)) {
            self.held_input_notice(turn, "held_turn_not_sent", message)
                .await;
        }
        self.flush_items().await;
    }

    pub(super) async fn held_input_notice(&mut self, turn: TurnId, code: &str, message: &str) {
        self.on_item(notice_item(Some(turn), held_notice(code, message)))
            .await;
    }
}

fn held_notice(code: &str, message: &str) -> Notice {
    Notice {
        severity: Severity::Warning,
        code: code.into(),
        message: message.into(),
        limit: None,
        compaction: None,
    }
}

pub(super) fn notice_item(turn: Option<TurnId>, notice: Notice) -> Item {
    Item {
        id: turn.map_or_else(ItemId::new, |turn| ItemId::from_uuid(turn.as_uuid())),
        turn,
        body: ItemBody::Notice(notice),
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
    }
}
