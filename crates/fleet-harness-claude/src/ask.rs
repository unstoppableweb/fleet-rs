//! Claude's native `AskUserQuestion` tool, answered through the permission
//! path.
//!
//! The CLI asks permission for the call like for any tool
//! (`can_use_tool`). Fleet shows it as structured questions
//! ([`ApprovalSubject::Questions`]) and answers by **allowing** the call with
//! `updatedInput` = the original input plus `answers` (question text to the
//! answer; picks of a multi-select joined with `", "`) and, where there is
//! something to say, `annotations` (question text to `{preview, notes,
//! unanswered}`). The tool's result then reads `The user answered: ...`.
//! Verified against `claude` 2.1.316 (`docs/research/questions.md`).
//!
//! `annotations[q].unanswered` (`skipped`, `dismissed`, `replied_in_chat`)
//! is sent only to a CLI whose `system/init` lists the
//! `ask_user_question_unanswered_v1` capability: an older CLI on a strict
//! host refuses the whole answer. The model never sees that field; it reads
//! the placeholder put in `answers` (`(skipped)`), which every CLI accepts.
//!
//! [`ApprovalSubject::Questions`]: fleet_core::event::ApprovalSubject::Questions

use fleet_core::question::{Answer, Question, QuestionInput, QuestionOption, Reply, Unanswered};
use serde_json::{Map, Value, json};

/// The tool's name.
pub(crate) const TOOL: &str = "AskUserQuestion";

/// The `system/init` capability that allows `annotations[q].unanswered`.
pub(crate) const UNANSWERED_CAPABILITY: &str = "ask_user_question_unanswered_v1";

/// The questions of an `AskUserQuestion` input, or `None` when the input is
/// not one fleet can answer faithfully (no questions, a question without
/// text, two questions with the same text: answers are keyed by it). Such a
/// call is shown as an ordinary tool permission instead.
pub(crate) fn questions(input: &Value) -> Option<Vec<Question>> {
    let raw = input.get("questions")?.as_array()?;
    let mut out: Vec<Question> = Vec::with_capacity(raw.len());
    for q in raw {
        let original = q.get("question")?.as_str()?;
        let text = original.trim();
        if text.is_empty() || out.iter().any(|o| o.id == original) {
            return None;
        }
        let str_of = |v: &Value, key: &str| {
            v.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let options = q
            .get("options")
            .and_then(Value::as_array)
            .map(|options| {
                options
                    .iter()
                    .filter_map(|o| {
                        Some(QuestionOption {
                            label: str_of(o, "label")?,
                            description: str_of(o, "description"),
                            preview: str_of(o, "preview"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.push(Question {
            // The original text, untrimmed: `answers` must be keyed by it.
            id: original.into(),
            header: q
                .get("header")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
            prompt: text.to_owned(),
            input: QuestionInput::Choice {
                options,
                multi_select: q
                    .get("multiSelect")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                // The CLI's own dialog always offers "Other".
                other: true,
            },
            required: false,
            secret: false,
            placeholder: None,
        });
    }
    (!out.is_empty()).then_some(out)
}

/// The `updatedInput` that answers the call: `input` plus `answers` and,
/// when any, `annotations`. `unanswered` says whether the CLI takes
/// `annotations[q].unanswered`.
pub(crate) fn updated_input(
    input: &Value,
    questions: &[Question],
    answers: &[Answer],
    unanswered: bool,
) -> Value {
    let mut out = match input {
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    };
    let mut texts = Map::new();
    let mut notes_of = Map::new();
    for answer in answers {
        let key = answer.question.to_string();
        texts.insert(key.clone(), Value::String(answer.reply.summary()));
        let mut note = Map::new();
        match &answer.reply {
            Reply::Given { chosen, notes, .. } => {
                // The preview of the option picked, as the CLI's own dialog
                // reports it.
                let preview = questions
                    .iter()
                    .find(|q| q.id == answer.question)
                    .and_then(|q| match chosen.as_slice() {
                        [one] => q.options().iter().find(|o| &o.label == one),
                        _ => None,
                    })
                    .and_then(|o| o.preview.clone());
                if let Some(preview) = preview {
                    note.insert("preview".into(), Value::String(preview));
                }
                if let Some(notes) = notes {
                    note.insert("notes".into(), Value::String(notes.clone()));
                }
            }
            Reply::Unanswered { reason } if unanswered => {
                let word = match reason {
                    Unanswered::Skipped => Some("skipped"),
                    Unanswered::Dismissed => Some("dismissed"),
                    Unanswered::RepliedInChat => Some("replied_in_chat"),
                    // A strict host refuses any other value.
                    Unanswered::Other => None,
                };
                if let Some(word) = word {
                    note.insert("unanswered".into(), json!(word));
                }
            }
            Reply::Unanswered { .. } | Reply::Unknown => {}
        }
        if !note.is_empty() {
            notes_of.insert(key, Value::Object(note));
        }
    }
    out.insert("answers".into(), Value::Object(texts));
    if !notes_of.is_empty() {
        out.insert("annotations".into(), Value::Object(notes_of));
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> Value {
        json!({"questions": [
            {"question": "Which planet?", "header": "Planet", "multiSelect": false, "options": [
                {"label": "Venus", "description": "Second"},
                {"label": "Mercury", "description": "First", "preview": "☿"}]},
            {"question": "Which colors?", "header": "Colors", "multiSelect": true, "options": [
                {"label": "Red", "description": "r"}, {"label": "Blue", "description": "b"}]}
        ]})
    }

    #[test]
    fn questions_keep_everything_and_key_by_text() {
        let qs = questions(&input()).unwrap();
        assert_eq!(qs.len(), 2);
        assert_eq!(qs[0].id, "Which planet?");
        assert_eq!(qs[0].header, "Planet");
        assert_eq!(qs[0].options()[1].preview.as_deref(), Some("☿"));
        assert!(qs[1].multi_select() && qs[1].takes_text() && !qs[1].required);
        // Duplicate texts cannot be answered apart: not handled as questions.
        let dup = json!({"questions": [{"question": "A?"}, {"question": "A?"}]});
        assert!(questions(&dup).is_none());
        assert!(questions(&json!({"questions": []})).is_none());
        assert!(questions(&json!({"command": "ls"})).is_none());
    }

    #[test]
    fn updated_input_carries_answers_and_annotations() {
        let input = input();
        let qs = questions(&input).unwrap();
        let answers = [
            Answer {
                question: "Which planet?".into(),
                reply: Reply::chosen(vec!["Mercury".into()]),
            },
            Answer {
                question: "Which colors?".into(),
                reply: Reply::Given {
                    chosen: vec!["Red".into(), "Blue".into()],
                    text: None,
                    notes: Some("blue most".into()),
                },
            },
        ];
        let out = updated_input(&input, &qs, &answers, true);
        assert_eq!(out["questions"], input["questions"]);
        assert_eq!(
            out["answers"],
            json!({"Which planet?": "Mercury", "Which colors?": "Red, Blue"})
        );
        assert_eq!(
            out["annotations"],
            json!({"Which planet?": {"preview": "☿"}, "Which colors?": {"notes": "blue most"}})
        );
    }

    #[test]
    fn unanswered_is_sent_only_when_the_cli_takes_it() {
        let input = input();
        let qs = questions(&input).unwrap();
        let answers = fleet_core::question::unanswered(&qs, Unanswered::Dismissed);
        let with = updated_input(&input, &qs, &answers, true);
        assert_eq!(with["answers"]["Which planet?"], "(dismissed)");
        assert_eq!(
            with["annotations"]["Which colors?"],
            json!({"unanswered": "dismissed"})
        );
        let without = updated_input(&input, &qs, &answers, false);
        assert_eq!(without["answers"]["Which colors?"], "(dismissed)");
        assert!(without.get("annotations").is_none());
    }
}
