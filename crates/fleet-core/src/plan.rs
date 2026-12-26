//! Plans an agent proposes for the person to approve.
//!
//! Codex in plan mode ends a turn with a proposed plan (a `<proposed_plan>`
//! block, or Codex's own `plan` item); the adapter asks the person through an
//! approval whose subject is [`ApprovalSubject::Plan`], offering what Canopy
//! offers: implement it, or keep planning (with a message saying what to
//! change). The turn that proposed it is over, so the request gates nothing in
//! the harness: the **daemon** answers it, like an async question. Implement
//! leaves plan mode and sends [`IMPLEMENT_PROMPT`] as the person's message;
//! keep planning sends the message (if any) and stays in plan mode.
//!
//! # Compatibility
//!
//! The subject is newer than the protocol's first version, so a client that
//! does not list the `approval.plan` feature in its `Hello` gets it as a
//! [`ApprovalSubject::Question`] whose prompt is [`prompt`] and whose options
//! are the same ([`ApprovalRequest::downgraded_for`]). Its answer (an option,
//! or free text, read as keep planning with that text) is understood as is.
//!
//! [`ApprovalSubject::Plan`]: crate::event::ApprovalSubject::Plan
//! [`ApprovalSubject::Question`]: crate::event::ApprovalSubject::Question
//! [`ApprovalRequest::downgraded_for`]: crate::event::ApprovalRequest::downgraded_for

use serde::{Deserialize, Serialize};

use crate::event::{ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, DecisionEffect};
use crate::ids::{ItemId, RequestId, TurnId};
use crate::model::PermissionMode;

/// Option id of "implement this plan".
pub const IMPLEMENT: &str = "implement";

/// Option id of "keep planning".
pub const KEEP_PLANNING: &str = "keep_planning";

/// The person's message that starts the implementation, in the same session
/// (Canopy's words, `apps/desktop-app/src/renderer/src/stores/chat/slices/plan.ts`).
pub const IMPLEMENT_PROMPT: &str = "Approved. Implement the plan.";

/// Longest plan an approval carries, in bytes; a longer one is cut (the
/// transcript keeps the whole item).
pub const MAX_PLAN_BYTES: usize = 256 * 1024;

/// What the request asks (Canopy's prompt, and Codex's own).
pub const QUESTION: &str = "Implement this plan?";

/// A proposed plan nobody has answered, as the session row keeps it
/// ([`crate::model::Session::pending_plan`]): enough to offer the same
/// request again from the transcript after a park or a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PendingPlan {
    /// The request that offers it (offered again under the same id).
    pub request: RequestId,
    /// The turn that proposed it.
    pub turn: TurnId,
    /// The transcript item holding the plan (`ItemBody::Plan` with its
    /// `markdown`).
    pub item: ItemId,
    /// The person approved the plan, and the session implements it when it
    /// next opens. Absent while the plan waits for an answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementing: Option<PlanImplement>,
    /// The claim of an implementation that goes to the agent in place
    ///, stored before the turn is sent, with `implementing`
    /// unset: a daemon that does not know this field sees a plan that waits
    /// for an answer, never one to implement. While it is there, whether
    /// that turn started is not known: no open implements it. The next open
    /// offers the plan again with a `plan_start_unknown` notice, and a
    /// person's Implement answer to the kept plan turns it into
    /// `implementing` (the retry on purpose).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<PlanImplement>,
}

/// An approved plan that the session implements when it next opens. A
/// pooled agent cannot leave plan mode in place, so the answer stores the new
/// mode and this record in one write, and the agent restarts for it. The
/// open implements the plan once and clears the record. A mode change by
/// the person before that clears it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PlanImplement {
    /// The mode the implementation runs in (the row's mode already).
    pub target: PermissionMode,
    /// The mode the session had before plan mode, kept with plan mode if a
    /// refusal puts it back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<PermissionMode>,
    /// The answer took the session out of plan mode, so a refusal puts plan
    /// mode back.
    #[serde(default)]
    pub from_plan: bool,
    /// Names this attempt: the answers that wait for it report what the
    /// open that finishes it did, not what a later attempt did.
    #[serde(default)]
    pub attempt: u64,
    /// Whether the approval came directly from the local person (app or CLI).
    #[serde(default)]
    pub local_person: bool,
}

impl PendingPlan {
    /// The request offering `plan` (the item's text) again.
    #[must_use]
    pub fn request(&self, plan: &str) -> ApprovalRequest {
        ApprovalRequest {
            id: self.request,
            turn: self.turn,
            item: Some(self.item),
            subject: ApprovalSubject::Plan { plan: clamp(plan) },
            options: options(),
        }
    }
}

/// The permission mode implementing a plan leaves plan mode for: the mode
/// the session had before it (`before`), else [`PermissionMode::Ask`];
/// never above a delegating parent's mode (`parent`), which caps it.
///
/// # Errors
///
/// The reason, when even the cap leaves no mode out of plan mode (the parent
/// itself is in plan mode).
pub fn implement_mode(
    before: Option<PermissionMode>,
    parent: Option<PermissionMode>,
) -> Result<PermissionMode, String> {
    let wanted = before
        .filter(|m| *m != PermissionMode::Plan)
        .unwrap_or(PermissionMode::Ask);
    match parent {
        Some(ceiling) if !wanted.within(ceiling) => {
            if ceiling == PermissionMode::Plan {
                Err(
                    "the delegating session is in plan mode; a delegate never gets more autonomy than its parent, so this plan cannot be implemented here"
                        .to_owned(),
                )
            } else {
                Ok(ceiling)
            }
        }
        _ => Ok(wanted),
    }
}

/// The options of a proposed plan, in display order.
#[must_use]
pub fn options() -> Vec<ApprovalOption> {
    vec![
        ApprovalOption {
            id: IMPLEMENT.into(),
            label: "Yes, implement this plan".into(),
            effect: DecisionEffect::AllowOnce,
        },
        ApprovalOption {
            id: KEEP_PLANNING.into(),
            label: "No, keep planning".into(),
            effect: DecisionEffect::DenyOnce,
        },
    ]
}

/// `plan` cut to [`MAX_PLAN_BYTES`] on a character boundary, with a note
/// when it was cut.
#[must_use]
pub fn clamp(plan: &str) -> String {
    if plan.len() <= MAX_PLAN_BYTES {
        return plan.to_owned();
    }
    let end = crate::session_credential::cut_end(plan, MAX_PLAN_BYTES);
    format!("{}\n\n[plan cut at {MAX_PLAN_BYTES} bytes]", &plan[..end])
}

/// The prompt of the downgraded request: the question, then the plan.
#[must_use]
pub fn prompt(plan: &str) -> String {
    format!("{QUESTION}\n\n{plan}")
}

/// The plan's title: its first heading (without its `#`s), else its first
/// line; `None` for an empty plan.
#[must_use]
pub fn title(plan: &str) -> Option<&str> {
    let lines = || plan.lines().map(str::trim).filter(|l| !l.is_empty());
    lines()
        .find(|l| l.starts_with('#'))
        .or_else(|| lines().next())
        .map(|l| l.trim_start_matches('#').trim())
        .filter(|l| !l.is_empty())
}

const OPEN: &[u8] = b"<proposed_plan>";
const CLOSE: &[u8] = b"</proposed_plan>";

/// The proposed plan in `text`: what the first `<proposed_plan>` block holds,
/// trimmed, or `None` when there is no closed block or it is empty. Canopy's
/// `extractProposedPlan`
/// (`/<proposed_plan>\s*([\s\S]*?)\s*<\/proposed_plan>/i`): the tags in any
/// case, the first block only, up to the first closing tag after its opening.
#[must_use]
pub fn extract_proposed_plan(text: &str) -> Option<&str> {
    let start = find_ascii_ci(text.as_bytes(), OPEN, 0)? + OPEN.len();
    let end = find_ascii_ci(text.as_bytes(), CLOSE, start)?;
    // Both tags are ASCII, so both offsets are character boundaries.
    let plan = text[start..end].trim();
    (!plan.is_empty()).then_some(plan)
}

/// Position of the first `needle` (ASCII) in `haystack` at or after `from`,
/// ignoring ASCII case.
fn find_ascii_ci(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    haystack
        .get(from..)?
        .windows(needle.len())
        .position(|w| w.eq_ignore_ascii_case(needle))
        .map(|at| at + from)
}

/// What a (vetted) decision on a proposed plan asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanAnswer {
    /// Leave plan mode and implement it.
    Implement,
    /// Stay in plan mode; send `feedback` to the agent when there is any.
    KeepPlanning {
        /// What to change, from the person.
        feedback: Option<String>,
    },
    /// Withdrawn: nothing is sent.
    Withdrawn,
}

/// Reads `decision` on a proposed plan whose offered option `effect`s are
/// already checked: an allowing option implements, a denying one keeps
/// planning with its message, free text keeps planning with that text.
#[must_use]
pub fn read(decision: &Decision) -> PlanAnswer {
    let feedback = |text: &Option<String>| {
        text.as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_owned)
    };
    match decision {
        Decision::Selected { effect, .. } if effect.allows() => PlanAnswer::Implement,
        Decision::Selected { message, .. } => PlanAnswer::KeepPlanning {
            feedback: feedback(message),
        },
        Decision::Answered { text } => PlanAnswer::KeepPlanning {
            feedback: feedback(&Some(text.clone())),
        },
        Decision::Answers { .. } | Decision::Cancelled => PlanAnswer::Withdrawn,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_title_is_the_first_heading_else_the_first_line() {
        assert_eq!(
            title("\n# Add retries\n\n## Key Decisions\n- one"),
            Some("Add retries")
        );
        assert_eq!(title("Intro line\n\n## Phase 1"), Some("Phase 1"));
        assert_eq!(title("just text"), Some("just text"));
        assert_eq!(title("  \n "), None);
        assert_eq!(title("#"), None);
    }

    #[test]
    fn a_long_plan_is_cut_on_a_character_boundary() {
        let plan = "é".repeat(MAX_PLAN_BYTES);
        let cut = clamp(&plan);
        assert!(cut.len() < plan.len());
        assert!(cut.ends_with(&format!("[plan cut at {MAX_PLAN_BYTES} bytes]")));
        assert_eq!(clamp("short"), "short");
    }

    #[test]
    fn implementing_restores_the_mode_before_plan_capped_by_the_parent() {
        use PermissionMode::{AcceptEdits, Ask, FullAccess, Plan};
        assert_eq!(implement_mode(None, None), Ok(Ask));
        assert_eq!(implement_mode(Some(Plan), None), Ok(Ask));
        assert_eq!(implement_mode(Some(AcceptEdits), None), Ok(AcceptEdits));
        assert_eq!(implement_mode(Some(FullAccess), None), Ok(FullAccess));
        // A delegate: never above its parent.
        assert_eq!(
            implement_mode(Some(FullAccess), Some(AcceptEdits)),
            Ok(AcceptEdits)
        );
        assert_eq!(implement_mode(Some(Ask), Some(FullAccess)), Ok(Ask));
        assert_eq!(implement_mode(None, Some(Ask)), Ok(Ask));
        // A parent in plan mode refuses it.
        assert!(implement_mode(Some(AcceptEdits), Some(Plan)).is_err());
        assert!(implement_mode(None, Some(Plan)).is_err());
    }

    /// A claim is stored so that a daemon that does not know `claim` (the
    /// older shape) reads no record to implement, and a row
    /// that such a daemon wrote reads with no claim.
    #[test]
    fn an_older_reader_sees_no_implementing_record_in_a_claim() {
        /// `PendingPlan` as an older daemon reads it.
        #[derive(Deserialize, Serialize)]
        struct OldPendingPlan {
            request: RequestId,
            turn: TurnId,
            item: ItemId,
            #[serde(default)]
            implementing: Option<OldPlanImplement>,
        }
        #[derive(Deserialize, Serialize)]
        struct OldPlanImplement {
            target: PermissionMode,
            #[serde(default)]
            from_plan: bool,
            #[serde(default)]
            attempt: u64,
        }
        let claimed = PendingPlan {
            request: RequestId::new(),
            turn: TurnId::new(),
            item: ItemId::new(),
            implementing: None,
            claim: Some(PlanImplement {
                target: PermissionMode::AcceptEdits,
                before: Some(PermissionMode::AcceptEdits),
                from_plan: true,
                attempt: 7,
                local_person: false,
            }),
        };
        let json = serde_json::to_string(&claimed).unwrap();
        let old: OldPendingPlan = serde_json::from_str(&json).unwrap();
        assert!(old.implementing.is_none(), "{json}");
        assert_eq!(old.request, claimed.request);
        // A row an older daemon wrote back.
        let rewritten = serde_json::to_string(&old).unwrap();
        let read: PendingPlan = serde_json::from_str(&rewritten).unwrap();
        assert_eq!(read.claim, None);
        assert_eq!(read.implementing, None);
    }

    #[test]
    fn a_pending_plan_offers_the_same_request_again() {
        let pending = PendingPlan {
            request: RequestId::new(),
            turn: TurnId::new(),
            item: ItemId::new(),
            implementing: None,
            claim: None,
        };
        let again = pending.request("# Plan");
        assert_eq!(again.id, pending.request);
        assert_eq!(again.turn, pending.turn);
        assert_eq!(again.item, Some(pending.item));
        assert_eq!(again.subject.plan(), Some("# Plan"));
        assert_eq!(again.options, options());
    }

    #[test]
    fn decisions_read_as_implement_keep_planning_or_withdrawn() {
        let pick = |id: &str, effect, message: Option<&str>| Decision::Selected {
            option: id.into(),
            effect,
            message: message.map(str::to_owned),
        };
        assert_eq!(
            read(&pick(IMPLEMENT, DecisionEffect::AllowOnce, Some("ignored"))),
            PlanAnswer::Implement
        );
        assert_eq!(
            read(&pick(
                KEEP_PLANNING,
                DecisionEffect::DenyOnce,
                Some(" add tests ")
            )),
            PlanAnswer::KeepPlanning {
                feedback: Some("add tests".into())
            }
        );
        assert_eq!(
            read(&pick(KEEP_PLANNING, DecisionEffect::DenyOnce, Some("  "))),
            PlanAnswer::KeepPlanning { feedback: None }
        );
        assert_eq!(
            read(&Decision::Answered {
                text: "use sqlite".into()
            }),
            PlanAnswer::KeepPlanning {
                feedback: Some("use sqlite".into())
            }
        );
        assert_eq!(read(&Decision::Cancelled), PlanAnswer::Withdrawn);
        let offered = options();
        assert_eq!(offered[0].id, IMPLEMENT);
        assert!(offered[0].effect.allows() && !offered[1].effect.allows());
    }

    #[test]
    fn a_plan_is_the_first_closed_block_trimmed() {
        assert_eq!(
            extract_proposed_plan("intro\n<proposed_plan>\n# Plan\n\n- a\n</proposed_plan>\nafter"),
            Some("# Plan\n\n- a")
        );
        // Any case, like the `i` flag.
        assert_eq!(
            extract_proposed_plan("<PROPOSED_PLAN>x</Proposed_Plan>"),
            Some("x")
        );
        // The first block of several.
        assert_eq!(
            extract_proposed_plan(
                "<proposed_plan>one</proposed_plan> <proposed_plan>two</proposed_plan>"
            ),
            Some("one")
        );
        // Lazy: up to the first closing tag, a nested opening included.
        assert_eq!(
            extract_proposed_plan(
                "<proposed_plan>a<proposed_plan>b</proposed_plan>c</proposed_plan>"
            ),
            Some("a<proposed_plan>b")
        );
        // An unclosed first block reaches the closing tag of a later one,
        // as the regex does.
        assert_eq!(
            extract_proposed_plan("<proposed_plan>a <proposed_plan>b</proposed_plan>"),
            Some("a <proposed_plan>b")
        );
        // Unicode around and inside is kept intact.
        assert_eq!(
            extract_proposed_plan("é<proposed_plan> ✓ ünï </proposed_plan>é"),
            Some("✓ ünï")
        );
    }

    #[test]
    fn no_block_an_unclosed_one_or_an_empty_one_is_no_plan() {
        for text in [
            "",
            "just a reply",
            "<proposed_plan>never closed",
            "</proposed_plan> closed before <proposed_plan>",
            "<proposed_plan>  \n </proposed_plan>",
            "<proposed_plan",
            "<proposed_plan>",
        ] {
            assert_eq!(extract_proposed_plan(text), None, "{text:?}");
        }
    }
}
