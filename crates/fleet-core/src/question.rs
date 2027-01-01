//! Structured questions an agent asks the person, and the answers.
//!
//! An agent asks through [`ApprovalSubject::Questions`]: Claude's
//! `AskUserQuestion` tool (through the permission path), Codex's
//! `item/tool/requestUserInput` server request (both **blocking**: the turn
//! waits) and Codex's agent messages that carry questions (**async**: the
//! turn goes on and the answer is sent as an ordinary message). The person
//! answers with [`Decision::Answers`], one [`Answer`] per question.
//!
//! Nothing here caps the number of questions or options: a harness may send
//! as many as it likes (Claude allows 1-4, Codex any number), and every
//! client lays them out without a limit.
//!
//! # Compatibility
//!
//! Both shapes are newer than the protocol's first version, so a client that
//! does not list the `approval.questions` feature in its `Hello` gets the
//! downgraded forms ([`ApprovalRequest::downgraded`],
//! [`Decision::downgraded`]): a [`ApprovalSubject::Question`] with a readable
//! prompt, and an [`Decision::Answered`] with readable text. Its answers
//! ([`Decision::Selected`] of a [`legacy_options`] choice, or free text) are
//! turned back into answers with [`answers_from_legacy`].
//!
//! [`ApprovalSubject::Questions`]: crate::event::ApprovalSubject::Questions
//! [`ApprovalSubject::Question`]: crate::event::ApprovalSubject::Question
//! [`ApprovalRequest::downgraded`]: crate::event::ApprovalRequest::downgraded
//! [`Decision::Answers`]: crate::event::Decision::Answers
//! [`Decision::Answered`]: crate::event::Decision::Answered
//! [`Decision::Selected`]: crate::event::Decision::Selected
//! [`Decision::downgraded`]: crate::event::Decision::downgraded

use std::fmt::Write as _;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::event::{ApprovalOption, Decision, DecisionEffect};

/// What a secret answer reads as anywhere but on its way to the agent.
pub const HIDDEN: &str = "[hidden]";

/// Prefix of the option ids [`legacy_options`] offers (`choice:0`, ...).
pub const CHOICE_PREFIX: &str = "choice:";

/// Whether the turn waits for the answer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionDelivery {
    /// The agent's turn is blocked until the questions are answered (Claude
    /// `AskUserQuestion`, Codex `requestUserInput`). The session is awaiting
    /// approval meanwhile.
    #[default]
    Blocking,
    /// The agent asked in passing and keeps working (a Codex agent message
    /// with questions). It gates nothing: the answer is sent to the session
    /// as an ordinary message (steered into a running turn, else starting
    /// one), and dismissing it sends nothing.
    Async,
}

impl QuestionDelivery {
    /// Whether the turn waits for the answer.
    #[must_use]
    pub const fn is_blocking(self) -> bool {
        matches!(self, Self::Blocking)
    }
}

/// One question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Question {
    /// The key the answer is given under: Codex's question id, Claude's
    /// question text. Unique within the request.
    pub id: CompactString,
    /// A very short label (a chip), e.g. `Auth method`. Empty when none.
    #[serde(default, skip_serializing_if = "CompactString::is_empty")]
    pub header: CompactString,
    /// The question itself.
    pub prompt: String,
    /// How it is answered.
    pub input: QuestionInput,
    /// Whether it must be answered (no Skip).
    #[serde(default, skip_serializing_if = "is_false")]
    pub required: bool,
    /// Whether the answer is a secret: typed masked, and shown and stored as
    /// [`HIDDEN`] everywhere but on its way to the agent.
    #[serde(default, skip_serializing_if = "is_false")]
    pub secret: bool,
    /// Hint for the text field, if the agent gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
}

#[expect(clippy::trivially_copy_pass_by_ref, reason = "serde's skip signature")]
const fn is_false(b: &bool) -> bool {
    !*b
}

/// How a [`Question`] is answered.
///
/// Forward-compatible: a kind newer than this build reads as
/// [`QuestionInput::Unknown`], which a client answers with free text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuestionInput {
    /// Pick from the options (any number of them; no cap).
    Choice {
        /// The options, in display order.
        options: Vec<QuestionOption>,
        /// Whether several may be picked.
        #[serde(default, skip_serializing_if = "is_false")]
        multi_select: bool,
        /// Whether the person may type their own answer instead.
        #[serde(default, skip_serializing_if = "is_false")]
        other: bool,
    },
    /// A line (or, `multiline`, a paragraph) of text.
    Text {
        /// Whether the answer may span lines.
        #[serde(default, skip_serializing_if = "is_false")]
        multiline: bool,
    },
    /// A number, typed as text.
    Number,
    /// A date, typed as text.
    Date,
    /// A kind newer than this build: answer with text.
    #[serde(other)]
    Unknown,
}

/// One option of a choice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionOption {
    /// What the person picks (and what the agent receives).
    pub label: String,
    /// What picking it means.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Content to show while the option is focused (a mockup, a snippet).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
}

impl QuestionOption {
    /// An option with only a label.
    #[must_use]
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            description: None,
            preview: None,
        }
    }
}

impl Question {
    /// The options of a choice (empty for any other kind).
    #[must_use]
    pub fn options(&self) -> &[QuestionOption] {
        match &self.input {
            QuestionInput::Choice { options, .. } => options,
            _ => &[],
        }
    }

    /// Whether several options may be picked.
    #[must_use]
    pub const fn multi_select(&self) -> bool {
        matches!(
            self.input,
            QuestionInput::Choice {
                multi_select: true,
                ..
            }
        )
    }

    /// Whether a typed answer is accepted (a choice that allows "other", or
    /// any kind that is not a choice).
    #[must_use]
    pub const fn takes_text(&self) -> bool {
        match self.input {
            QuestionInput::Choice { other, .. } => other,
            _ => true,
        }
    }
}

/// The answer to one [`Question`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answer {
    /// The [`Question::id`] it answers.
    pub question: CompactString,
    /// What the person did.
    pub reply: Reply,
}

/// What the person did with a question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reply {
    /// Answered: options picked, text typed, or both.
    Given {
        /// Labels of the picked options, in the question's order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        chosen: Vec<String>,
        /// The typed answer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        /// Notes the person added to a pick.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notes: Option<String>,
    },
    /// Not answered.
    Unanswered {
        /// How it went unanswered.
        reason: Unanswered,
    },
    /// A reply kind newer than this build: read as skipped.
    #[serde(other)]
    Unknown,
}

impl Reply {
    /// Options picked, nothing typed.
    #[must_use]
    pub const fn chosen(chosen: Vec<String>) -> Self {
        Self::Given {
            chosen,
            text: None,
            notes: None,
        }
    }

    /// A typed answer.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Given {
            chosen: Vec::new(),
            text: Some(text.into()),
            notes: None,
        }
    }

    /// Skipped by the person.
    #[must_use]
    pub const fn skipped() -> Self {
        Self::Unanswered {
            reason: Unanswered::Skipped,
        }
    }

    /// The reply as one line for a person (and the agent): the picks joined
    /// with commas, then the typed text; `(skipped)` and the like otherwise.
    #[must_use]
    pub fn summary(&self) -> String {
        match self {
            Self::Given { chosen, text, .. } => {
                let mut parts: Vec<&str> = chosen.iter().map(String::as_str).collect();
                if let Some(text) = text.as_deref() {
                    parts.push(text);
                }
                parts.join(", ")
            }
            Self::Unanswered { reason } => reason.placeholder().to_owned(),
            Self::Unknown => Unanswered::Other.placeholder().to_owned(),
        }
    }
}

/// How a question went unanswered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unanswered {
    /// The person skipped it.
    Skipped,
    /// The person closed the card.
    Dismissed,
    /// The person wrote in the chat instead.
    RepliedInChat,
    /// A reason newer than this build.
    #[serde(other)]
    Other,
}

impl Unanswered {
    /// The text an agent reads for it.
    #[must_use]
    pub const fn placeholder(self) -> &'static str {
        match self {
            Self::Skipped | Self::Other => "(skipped)",
            Self::Dismissed => "(dismissed)",
            Self::RepliedInChat => "(answered in the chat instead)",
        }
    }
}

/// Why a set of answers does not fit its questions. A number is the place of the question: its id
/// can be a text of the agent, which must not stand in an error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AnswerError {
    /// An answer names a question that was not asked.
    #[error("no question `{0}` was asked")]
    UnknownQuestion(CompactString),
    /// Two answers for one question.
    #[error("question `{0}` is answered twice")]
    Duplicate(CompactString),
    /// A pick that is not one of the question's options.
    #[error("`{label}` is not an option of question `{question}`")]
    NotOffered {
        /// The question.
        question: CompactString,
        /// The label sent.
        label: String,
    },
    /// Several picks for a single-select question.
    #[error("question {0} takes one option")]
    TooMany(usize),
    /// Text for a question that only takes its options.
    #[error("question {0} takes one of its options, not text")]
    TextNotAllowed(usize),
    /// A required question left unanswered.
    #[error("question {0} must be answered")]
    Required(usize),
    /// An option id from the legacy form that names no option.
    #[error("option `{0}` was not offered for this request")]
    UnknownChoice(CompactString),
}

/// Checks `answers` against `questions` and returns exactly one answer per
/// question, in the questions' order: a question with no answer is skipped
/// (or refused when required), an empty pick-and-text is skipped, typed text
/// is trimmed.
///
/// # Errors
///
/// The first [`AnswerError`] found.
pub fn vet(questions: &[Question], answers: Vec<Answer>) -> Result<Vec<Answer>, AnswerError> {
    let mut slots: Vec<Option<Reply>> = vec![None; questions.len()];
    for Answer { question, reply } in answers {
        let Some(at) = questions.iter().position(|q| q.id == question) else {
            return Err(AnswerError::UnknownQuestion(question));
        };
        if slots[at].is_some() {
            return Err(AnswerError::Duplicate(question));
        }
        slots[at] = Some(vet_reply(&questions[at], at + 1, reply)?);
    }
    questions
        .iter()
        .zip(slots)
        .enumerate()
        .map(|(at, (q, reply))| {
            let reply = reply.unwrap_or_else(Reply::skipped);
            // A required question cannot be skipped, but the card can always
            // be closed, and the person can always write instead.
            let excused = matches!(
                reply,
                Reply::Given { .. }
                    | Reply::Unanswered {
                        reason: Unanswered::Dismissed | Unanswered::RepliedInChat
                    }
            );
            if q.required && !excused {
                return Err(AnswerError::Required(at + 1));
            }
            Ok(Answer {
                question: q.id.clone(),
                reply,
            })
        })
        .collect()
}

fn vet_reply(q: &Question, number: usize, reply: Reply) -> Result<Reply, AnswerError> {
    let Reply::Given {
        chosen,
        text,
        notes,
    } = reply
    else {
        // A reply kind newer than this build goes on as a skip.
        return Ok(match reply {
            Reply::Unknown => Reply::skipped(),
            other => other,
        });
    };
    let text = text.map(|t| t.trim().to_owned()).filter(|t| !t.is_empty());
    let notes = notes.map(|t| t.trim().to_owned()).filter(|t| !t.is_empty());
    if text.is_some() && !q.takes_text() {
        return Err(AnswerError::TextNotAllowed(number));
    }
    let options = q.options();
    for label in &chosen {
        if !options.iter().any(|o| &o.label == label) {
            return Err(AnswerError::NotOffered {
                question: q.id.clone(),
                label: label.clone(),
            });
        }
    }
    if !q.multi_select() && chosen.len() + usize::from(text.is_some()) > 1 {
        return Err(AnswerError::TooMany(number));
    }
    if chosen.is_empty() && text.is_none() {
        return Ok(Reply::skipped());
    }
    // Picks in the question's order, each once.
    let chosen = options
        .iter()
        .filter(|o| chosen.contains(&o.label))
        .map(|o| o.label.clone())
        .collect();
    Ok(Reply::Given {
        chosen,
        text,
        notes,
    })
}

/// The question `key` names: its id, else its 1-based number (how a person
/// names it on a command line).
#[must_use]
pub fn find<'a>(questions: &'a [Question], key: &str) -> Option<&'a Question> {
    let key = key.trim();
    questions.iter().find(|q| q.id.trim() == key).or_else(|| {
        key.parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
            .and_then(|i| questions.get(i))
    })
}

impl Question {
    /// The label of the option `key` names: a label (ignoring ASCII case),
    /// else its 1-based number.
    #[must_use]
    pub fn option_label(&self, key: &str) -> Option<&str> {
        let key = key.trim();
        let options = self.options();
        options
            .iter()
            .find(|o| o.label.eq_ignore_ascii_case(key))
            .or_else(|| {
                key.parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .and_then(|i| options.get(i))
            })
            .map(|o| o.label.as_str())
    }
}

/// Hides every pick, typed answer and note (`HIDDEN`): for answers whose
/// questions are not known, so which were secret is not either.
pub fn redact_all(answers: &mut [Answer]) {
    for answer in answers {
        if let Reply::Given {
            chosen,
            text,
            notes,
        } = &mut answer.reply
        {
            for c in chosen.iter_mut() {
                HIDDEN.clone_into(c);
            }
            if let Some(t) = text {
                HIDDEN.clone_into(t);
            }
            *notes = None;
        }
    }
}

/// Every question unanswered for `reason` (Skip all, close the card).
#[must_use]
pub fn unanswered(questions: &[Question], reason: Unanswered) -> Vec<Answer> {
    questions
        .iter()
        .map(|q| Answer {
            question: q.id.clone(),
            reply: Reply::Unanswered { reason },
        })
        .collect()
}

/// The options a client without structured questions is offered: one per
/// choice of a lone single-select question, with ids `choice:<index>`.
/// Empty otherwise (such a client answers with free text).
#[must_use]
pub fn legacy_options(questions: &[Question]) -> Vec<ApprovalOption> {
    match questions {
        [only] if !only.multi_select() => only
            .options()
            .iter()
            .enumerate()
            .map(|(i, o)| ApprovalOption {
                id: format!("{CHOICE_PREFIX}{i}").into(),
                label: o.label.as_str().into(),
                effect: DecisionEffect::AllowOnce,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Turns a legacy answer (a [`legacy_options`] pick, or free text) into
/// answers. Free text answers a lone question whole (a label or its number
/// picks that option, anything else is typed text); for several questions it
/// is read one line per question, in order, and an empty or missing line
/// skips one.
///
/// # Errors
///
/// [`AnswerError::UnknownChoice`] for a pick that was not offered, and
/// whatever [`vet`] finds.
pub fn answers_from_legacy(
    questions: &[Question],
    decision: &Decision,
) -> Result<Option<Vec<Answer>>, AnswerError> {
    let answers = match decision {
        Decision::Selected { option, .. } => {
            let label = option
                .strip_prefix(CHOICE_PREFIX)
                .and_then(|i| i.parse::<usize>().ok())
                .and_then(|i| match questions {
                    [only] => only.options().get(i),
                    _ => None,
                })
                .ok_or_else(|| AnswerError::UnknownChoice(option.clone()))?;
            vec![Answer {
                question: questions[0].id.clone(),
                reply: Reply::chosen(vec![label.label.clone()]),
            }]
        }
        Decision::Answered { text } => match questions {
            [only] => vec![Answer {
                question: only.id.clone(),
                reply: reply_from_line(only, text.trim()),
            }],
            many => {
                let mut lines = text.lines();
                many.iter()
                    .map(|q| Answer {
                        question: q.id.clone(),
                        reply: reply_from_line(q, lines.next().unwrap_or("").trim()),
                    })
                    .collect()
            }
        },
        Decision::Answers { .. } | Decision::Cancelled => return Ok(None),
    };
    vet(questions, answers).map(Some)
}

fn reply_from_line(q: &Question, line: &str) -> Reply {
    if line.is_empty() {
        return Reply::skipped();
    }
    let options = q.options();
    let by_label = options.iter().find(|o| o.label.eq_ignore_ascii_case(line));
    let by_number = line
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_sub(1))
        .and_then(|i| options.get(i));
    // Unmatched text for a choice that takes none is refused by `vet`, with
    // a reason the person can act on.
    by_label.or(by_number).map_or_else(
        || Reply::text(line),
        |o| Reply::chosen(vec![o.label.clone()]),
    )
}

/// Replaces the answers to secret questions with [`HIDDEN`] (what events,
/// transcripts and logs carry).
pub fn redact(questions: &[Question], answers: &mut [Answer]) {
    for answer in answers {
        let secret = questions
            .iter()
            .any(|q| q.id == answer.question && q.secret);
        if !secret {
            continue;
        }
        if let Reply::Given {
            chosen,
            text,
            notes,
        } = &mut answer.reply
        {
            for c in chosen.iter_mut() {
                HIDDEN.clone_into(c);
            }
            if let Some(t) = text {
                HIDDEN.clone_into(t);
            }
            *notes = None;
        }
    }
}

/// The questions as readable text (for a client without structured
/// questions, and the CLI): each question on its own line with its header,
/// its options numbered under it.
#[must_use]
pub fn render_questions(questions: &[Question]) -> String {
    let mut out = String::new();
    for (n, q) in questions.iter().enumerate() {
        if n > 0 {
            out.push('\n');
        }
        if questions.len() > 1 {
            let _ = write!(out, "{}. ", n + 1);
        }
        if !q.header.is_empty() {
            let _ = write!(out, "[{}] ", q.header);
        }
        out.push_str(q.prompt.trim());
        let flags = [
            (q.multi_select(), "pick any"),
            (!q.required, "optional"),
            (q.secret, "secret"),
        ];
        let flags: Vec<&str> = flags
            .iter()
            .filter(|(on, _)| *on)
            .map(|(_, f)| *f)
            .collect();
        if !flags.is_empty() {
            let _ = write!(out, " ({})", flags.join(", "));
        }
        for (i, o) in q.options().iter().enumerate() {
            let _ = write!(out, "\n   {}) {}", i + 1, o.label);
            if let Some(d) = o.description.as_deref().filter(|d| !d.is_empty()) {
                let _ = write!(out, ": {d}");
            }
        }
        if matches!(q.input, QuestionInput::Choice { other: true, .. }) {
            out.push_str("\n   or type your own answer");
        }
    }
    out
}

/// Question-and-answer text, one pair per question (what an async answer
/// sends to the agent, and what a transcript record shows). Secret answers
/// read as [`HIDDEN`] unless `reveal`.
#[must_use]
pub fn render_answers(questions: &[Question], answers: &[Answer], reveal: bool) -> String {
    pairs(questions, answers, reveal, "\n")
}

/// [`render_answers`] with `nl` as the line break after a question and before a note.
pub(crate) fn pairs(questions: &[Question], answers: &[Answer], reveal: bool, nl: &str) -> String {
    let mut out = String::new();
    for answer in answers {
        let q = questions.iter().find(|q| q.id == answer.question);
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        let prompt = q.map_or(answer.question.as_str(), |q| q.prompt.trim());
        let hidden = q.is_some_and(|q| q.secret) && !reveal;
        let reply = match &answer.reply {
            Reply::Given { .. } if hidden => HIDDEN.to_owned(),
            reply => reply.summary(),
        };
        let _ = write!(out, "{prompt}{nl}{reply}");
        if let Reply::Given {
            notes: Some(notes), ..
        } = &answer.reply
            && !hidden
        {
            let _ = write!(out, "{nl}Notes: {notes}");
        }
    }
    out
}

/// The answers as one line per question, `id: reply` (the downgraded
/// [`Decision::Answered`] text; the ids are all an event carries).
#[must_use]
pub fn answers_line(answers: &[Answer]) -> String {
    answers
        .iter()
        .map(|a| format!("{}: {}", a.question, a.reply.summary()))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choice(id: &str, labels: &[&str], multi: bool, other: bool) -> Question {
        Question {
            id: id.into(),
            header: CompactString::default(),
            prompt: format!("{id}?"),
            input: QuestionInput::Choice {
                options: labels.iter().map(|l| QuestionOption::new(*l)).collect(),
                multi_select: multi,
                other,
            },
            required: false,
            secret: false,
            placeholder: None,
        }
    }

    fn text_q(id: &str) -> Question {
        Question {
            input: QuestionInput::Text { multiline: false },
            ..choice(id, &[], false, false)
        }
    }

    fn given(chosen: &[&str], text: Option<&str>) -> Reply {
        Reply::Given {
            chosen: chosen.iter().map(|s| (*s).to_owned()).collect(),
            text: text.map(str::to_owned),
            notes: None,
        }
    }

    #[test]
    fn vet_orders_fills_and_validates() {
        let qs = [
            choice("planet", &["Venus", "Mercury"], false, false),
            choice("colors", &["Red", "Green", "Blue"], true, true),
            text_q("name"),
        ];
        let out = vet(
            &qs,
            vec![
                Answer {
                    question: "colors".into(),
                    reply: given(&["Blue", "Red"], Some("  teal ")),
                },
                Answer {
                    question: "planet".into(),
                    reply: given(&["Mercury"], None),
                },
            ],
        )
        .unwrap();
        assert_eq!(out[0].reply, given(&["Mercury"], None));
        // Picks in the question's order; text trimmed.
        assert_eq!(out[1].reply, given(&["Red", "Blue"], Some("teal")));
        assert_eq!(out[2].reply, Reply::skipped());

        let bad = |answers| vet(&qs, answers).unwrap_err();
        assert_eq!(
            bad(vec![Answer {
                question: "moon".into(),
                reply: Reply::skipped()
            }]),
            AnswerError::UnknownQuestion("moon".into())
        );
        assert!(matches!(
            bad(vec![Answer {
                question: "planet".into(),
                reply: given(&["Pluto"], None)
            }]),
            AnswerError::NotOffered { .. }
        ));
        assert_eq!(
            bad(vec![Answer {
                question: "planet".into(),
                reply: given(&["Venus", "Mercury"], None)
            }]),
            AnswerError::TooMany(1)
        );
        assert_eq!(
            bad(vec![Answer {
                question: "planet".into(),
                reply: given(&[], Some("Pluto"))
            }]),
            AnswerError::TextNotAllowed(1)
        );
        let mut required = qs.clone();
        required[2].required = true;
        assert_eq!(
            vet(&required, Vec::new()).unwrap_err(),
            AnswerError::Required(3)
        );
    }

    #[test]
    fn a_required_question_can_be_dismissed_or_answered_in_chat_but_not_skipped() {
        let mut q = text_q("name");
        q.required = true;
        let qs = [q];
        assert_eq!(
            vet(&qs, unanswered(&qs, Unanswered::Skipped)).unwrap_err(),
            AnswerError::Required(1)
        );
        for reason in [Unanswered::Dismissed, Unanswered::RepliedInChat] {
            let out = vet(&qs, unanswered(&qs, reason)).unwrap();
            assert_eq!(out[0].reply, Reply::Unanswered { reason });
        }
    }

    #[test]
    fn questions_are_found_by_trimmed_id_or_number() {
        let qs = [text_q(" Which planet? "), text_q("name")];
        assert_eq!(find(&qs, "Which planet?").unwrap().id, " Which planet? ");
        assert_eq!(find(&qs, " 2 ").unwrap().id, "name");
        assert!(find(&qs, "3").is_none());
    }

    #[test]
    fn a_newer_reply_kind_reads_as_a_skip() {
        let r: Reply =
            serde_json::from_value(serde_json::json!({"kind": "voice", "clip": "x"})).unwrap();
        assert_eq!(r, Reply::Unknown);
        assert_eq!(r.summary(), "(skipped)");
        let qs = [text_q("name")];
        let out = vet(
            &qs,
            vec![Answer {
                question: "name".into(),
                reply: Reply::Unknown,
            }],
        )
        .unwrap();
        assert_eq!(out[0].reply, Reply::skipped());
    }

    #[test]
    fn redact_all_hides_every_answer() {
        let mut answers = vec![Answer {
            question: "a".into(),
            reply: Reply::Given {
                chosen: vec!["x".into()],
                text: Some("y".into()),
                notes: Some("z".into()),
            },
        }];
        redact_all(&mut answers);
        assert_eq!(
            answers[0].reply,
            Reply::Given {
                chosen: vec![HIDDEN.into()],
                text: Some(HIDDEN.into()),
                notes: None
            }
        );
    }

    #[test]
    fn many_questions_have_no_cap() {
        let qs: Vec<Question> = (0..40).map(|i| text_q(&format!("q{i}"))).collect();
        let answers = (0..40)
            .map(|i| Answer {
                question: format!("q{i}").into(),
                reply: Reply::text(format!("a{i}")),
            })
            .collect();
        assert_eq!(vet(&qs, answers).unwrap().len(), 40);
    }

    #[test]
    fn legacy_answers_map_to_structured_ones() {
        let one = [choice("planet", &["Venus", "Mercury"], false, true)];
        let opts = legacy_options(&one);
        assert_eq!(opts.len(), 2);
        assert_eq!(opts[1].id, "choice:1");
        let picked = answers_from_legacy(
            &one,
            &Decision::Selected {
                option: "choice:1".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(picked[0].reply, given(&["Mercury"], None));
        let typed = |text: &str| {
            answers_from_legacy(&one, &Decision::Answered { text: text.into() })
                .unwrap()
                .unwrap()[0]
                .reply
                .clone()
        };
        assert_eq!(typed("mercury"), given(&["Mercury"], None));
        assert_eq!(typed("1"), given(&["Venus"], None));
        assert_eq!(typed("Pluto"), Reply::text("Pluto"));
        assert!(
            answers_from_legacy(
                &one,
                &Decision::Selected {
                    option: "allow".into(),
                    effect: DecisionEffect::AllowOnce,
                    message: None
                }
            )
            .is_err()
        );

        let many = [
            choice("a", &["X", "Y"], true, false),
            text_q("b"),
            text_q("c"),
        ];
        assert_eq!(legacy_options(&many), vec![]);
        let out = answers_from_legacy(
            &many,
            &Decision::Answered {
                text: "y\n\nhi".into(),
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(out[0].reply, given(&["Y"], None));
        assert_eq!(out[1].reply, Reply::skipped());
        assert_eq!(out[2].reply, Reply::text("hi"));
        assert_eq!(
            answers_from_legacy(&many, &Decision::Cancelled).unwrap(),
            None
        );
    }

    #[test]
    fn secrets_never_render_or_survive_redaction() {
        let mut q = text_q("token");
        q.secret = true;
        let qs = [q, text_q("name")];
        let mut answers = vec![
            Answer {
                question: "token".into(),
                reply: Reply::text("s3cr3t"),
            },
            Answer {
                question: "name".into(),
                reply: Reply::text("Alex"),
            },
        ];
        let shown = render_answers(&qs, &answers, false);
        assert!(!shown.contains("s3cr3t") && shown.contains(HIDDEN) && shown.contains("Alex"));
        // The line breaks that an agent reads, to the letter.
        assert_eq!(shown, "token?\n[hidden]\n\nname?\nAlex");
        assert!(render_answers(&qs, &answers, true).contains("s3cr3t"));
        redact(&qs, &mut answers);
        assert_eq!(answers[0].reply, Reply::text(HIDDEN));
        assert_eq!(answers[1].reply, Reply::text("Alex"));
    }

    #[test]
    fn rendering_reads_well() {
        let mut q = choice("planet", &["Venus", "Mercury"], false, true);
        q.header = "Planet".into();
        if let QuestionInput::Choice { options, .. } = &mut q.input {
            options[0].description = Some("Second".into());
        }
        assert_eq!(
            render_questions(&[q]),
            "[Planet] planet? (optional)\n   1) Venus: Second\n   2) Mercury\n   or type your own answer"
        );
        let answers = [
            Answer {
                question: "a".into(),
                reply: given(&["X", "Y"], Some("z")),
            },
            Answer {
                question: "b".into(),
                reply: Reply::Unanswered {
                    reason: Unanswered::Dismissed,
                },
            },
        ];
        assert_eq!(answers_line(&answers), "a: X, Y, z\nb: (dismissed)");
    }

    #[test]
    fn unknown_kinds_and_reasons_decode() {
        let q: QuestionInput =
            serde_json::from_value(serde_json::json!({"kind": "slider"})).unwrap();
        assert_eq!(q, QuestionInput::Unknown);
        let r: Unanswered = serde_json::from_value(serde_json::json!("timed_out")).unwrap();
        assert_eq!(r, Unanswered::Other);
    }
}
