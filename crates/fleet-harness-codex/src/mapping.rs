//! Fleet ↔ Codex vocabulary: permission modes and approval decisions.
//!
//! # Permission mode → approval policy + sandbox (defaults)
//!
//! | `PermissionMode` | `approvalPolicy` | sandbox            | Behaviour |
//! |------------------|------------------|--------------------|-----------|
//! | `Ask`            | `untrusted`      | read-only, no net  | everything that is not a known-safe read asks |
//! | `AcceptEdits`    | `on-request`     | workspace-write    | edits inside the workspace run; the model asks to escalate |
//! | `Plan`           | `never`          | read-only, no net  | nothing can write or reach the network; no prompts (+ Codex `plan` collaboration mode when the model is known) |
//! | `FullAccess`     | `never`          | danger-full-access | everything runs |
//!
//! The table is configurable through [`ModePolicies`]. Policies are sent on
//! `thread/start|resume` **and on every `turn/start`** (Codex applies a turn's
//! override to that turn and later ones, so a mode change takes effect on the
//! next turn; a running turn cannot be de-escalated, interrupt first).

use fleet_core::event::{ApprovalOption, Decision, DecisionEffect};
use fleet_core::model::PermissionMode;
use fleet_core::question::{self, QuestionInput, QuestionOption, Reply};
use fleet_harness::HarnessError;
use serde_json::{Value, json};

use crate::protocol::items::AsyncQuestion;
use crate::protocol::requests::{ApprovalPolicy, SandboxMode, SandboxPolicy};
use crate::protocol::server_requests::{Question, decision_result, review_decision_result};

/// Approval + sandbox for one permission mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModePolicy {
    /// When Codex asks.
    pub approval: ApprovalPolicy,
    /// What the sandbox allows.
    pub sandbox: SandboxMode,
    /// Whether sandboxed commands may use the network.
    pub network_access: bool,
}

impl ModePolicy {
    /// The per-turn sandbox policy equivalent of [`Self::sandbox`].
    #[must_use]
    pub fn sandbox_policy(&self) -> SandboxPolicy {
        match self.sandbox {
            SandboxMode::ReadOnly => SandboxPolicy::ReadOnly {
                network_access: self.network_access,
            },
            SandboxMode::WorkspaceWrite => SandboxPolicy::WorkspaceWrite {
                network_access: self.network_access,
            },
            SandboxMode::DangerFullAccess => SandboxPolicy::DangerFullAccess,
        }
    }
}

/// The policy table, one entry per [`PermissionMode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModePolicies {
    /// [`PermissionMode::Ask`].
    pub ask: ModePolicy,
    /// [`PermissionMode::AcceptEdits`].
    pub accept_edits: ModePolicy,
    /// [`PermissionMode::Plan`].
    pub plan: ModePolicy,
    /// [`PermissionMode::FullAccess`].
    pub full_access: ModePolicy,
}

impl Default for ModePolicies {
    fn default() -> Self {
        Self {
            ask: ModePolicy {
                approval: ApprovalPolicy::Untrusted,
                sandbox: SandboxMode::ReadOnly,
                network_access: false,
            },
            accept_edits: ModePolicy {
                approval: ApprovalPolicy::OnRequest,
                sandbox: SandboxMode::WorkspaceWrite,
                network_access: false,
            },
            plan: ModePolicy {
                approval: ApprovalPolicy::Never,
                sandbox: SandboxMode::ReadOnly,
                network_access: false,
            },
            full_access: ModePolicy {
                approval: ApprovalPolicy::Never,
                sandbox: SandboxMode::DangerFullAccess,
                network_access: true,
            },
        }
    }
}

impl ModePolicies {
    /// The policy for `mode`.
    #[must_use]
    pub fn get(&self, mode: PermissionMode) -> ModePolicy {
        match mode {
            PermissionMode::Ask => self.ask,
            PermissionMode::AcceptEdits => self.accept_edits,
            PermissionMode::Plan => self.plan,
            PermissionMode::FullAccess => self.full_access,
        }
    }
}

/// What a pending server request is, i.e. how to answer it.
#[derive(Debug, Clone)]
pub(crate) enum ApprovalKind {
    /// `item/commandExecution/requestApproval`.
    Command,
    /// `item/fileChange/requestApproval`.
    FileChange,
    /// `item/permissions/requestApproval` (the requested profile is echoed on grant).
    Permissions { requested: Value },
    /// `item/tool/requestUserInput`, as fleet's questions (ids are Codex's).
    UserInput { questions: Vec<question::Question> },
    /// `mcpServer/elicitation/request` that asks permission for a tool call.
    McpToolCall,
    /// Legacy `execCommandApproval`.
    LegacyExec,
    /// Legacy `applyPatchApproval`.
    LegacyPatch,
}

fn option(id: &str, label: &str, effect: DecisionEffect) -> ApprovalOption {
    ApprovalOption {
        id: id.into(),
        label: label.into(),
        effect,
    }
}

impl ApprovalKind {
    /// The options offered to the user, in display order.
    pub(crate) fn options(&self) -> Vec<ApprovalOption> {
        match self {
            Self::Command
            | Self::FileChange
            | Self::Permissions { .. }
            | Self::LegacyExec
            | Self::LegacyPatch => vec![
                option("allow", "Allow", DecisionEffect::AllowOnce),
                option(
                    "allow_session",
                    "Allow for this session",
                    DecisionEffect::AllowAlways,
                ),
                option("deny", "Deny", DecisionEffect::DenyOnce),
            ],
            Self::McpToolCall => vec![
                option("allow", "Allow", DecisionEffect::AllowOnce),
                option("deny", "Deny", DecisionEffect::DenyOnce),
            ],
            // Answered with `Decision::Answers` (the daemon turns a legacy
            // client's pick or text into answers first).
            Self::UserInput { .. } => Vec::new(),
        }
    }

    /// Whether the decision lets the gated action proceed (`None` for
    /// questions, which gate nothing).
    pub(crate) fn allows(&self, decision: &Decision) -> Option<bool> {
        if matches!(self, Self::UserInput { .. }) {
            return None;
        }
        Some(matches!(decision, Decision::Selected { effect, .. } if effect.allows()))
    }

    /// The JSON-RPC result that carries `decision` back to Codex.
    pub(crate) fn reply(&self, decision: &Decision) -> Result<Value, HarnessError> {
        use DecisionEffect::{AllowAlways, AllowOnce, DenyAlways, DenyOnce};
        let no_free_text =
            || HarnessError::Protocol("an approval cannot be answered with free text".to_owned());
        match self {
            Self::Command | Self::FileChange => {
                let word = match decision {
                    Decision::Cancelled => "cancel",
                    Decision::Answered { .. } | Decision::Answers { .. } => {
                        return Err(no_free_text());
                    }
                    Decision::Selected { effect, .. } => match effect {
                        AllowOnce => "accept",
                        AllowAlways => "acceptForSession",
                        DenyOnce | DenyAlways => "decline",
                    },
                };
                Ok(decision_result(word))
            }
            Self::LegacyExec | Self::LegacyPatch => match decision {
                Decision::Cancelled => Ok(review_decision_result("abort")),
                Decision::Answered { .. } | Decision::Answers { .. } => Err(no_free_text()),
                Decision::Selected {
                    effect: AllowOnce, ..
                } => Ok(review_decision_result("approved")),
                Decision::Selected {
                    effect: AllowAlways,
                    ..
                } => Ok(review_decision_result("approved_for_session")),
                Decision::Selected { message, .. } => Ok(json!({
                    "decision": { "denied": {
                        "rejection": message.clone().unwrap_or_else(|| "denied".to_owned())
                    } }
                })),
            },
            Self::Permissions { requested } => match decision {
                Decision::Answered { .. } | Decision::Answers { .. } => Err(no_free_text()),
                Decision::Selected {
                    effect: AllowOnce, ..
                } => Ok(json!({ "permissions": requested, "scope": "turn" })),
                Decision::Selected {
                    effect: AllowAlways,
                    ..
                } => Ok(json!({ "permissions": requested, "scope": "session" })),
                // Deny / cancel: grant nothing.
                Decision::Selected { .. } | Decision::Cancelled => {
                    Ok(json!({ "permissions": {}, "scope": "turn" }))
                }
            },
            Self::McpToolCall => match decision {
                Decision::Cancelled => Ok(json!({ "action": "cancel" })),
                Decision::Answered { .. } | Decision::Answers { .. } => Err(no_free_text()),
                Decision::Selected { effect, .. } if effect.allows() => {
                    Ok(json!({ "action": "accept" }))
                }
                Decision::Selected { .. } => Ok(json!({ "action": "decline" })),
            },
            Self::UserInput { .. } => {
                let answers = match decision {
                    Decision::Cancelled => serde_json::Map::new(),
                    Decision::Answers { answers } => answers
                        .iter()
                        .map(|a| {
                            (
                                a.question.to_string(),
                                json!({ "answers": answer_values(&a.reply) }),
                            )
                        })
                        .collect(),
                    Decision::Selected { .. } | Decision::Answered { .. } => {
                        return Err(HarnessError::Protocol(
                            "questions are answered with answers".to_owned(),
                        ));
                    }
                };
                Ok(json!({ "answers": answers }))
            }
        }
    }
}

/// Resolves a caller's decision against the options this adapter offered.
///
/// The `effect` the caller attached is advisory and untrusted: a client that
/// sends `{option: "deny", effect: AllowAlways}` must get a denial. The
/// returned decision carries the *offered* option's effect.
pub(crate) fn resolve_decision(
    kind: &ApprovalKind,
    offered: &[ApprovalOption],
    decision: Decision,
) -> Result<Decision, HarnessError> {
    if let ApprovalKind::UserInput { questions } = kind {
        return match decision {
            Decision::Cancelled => Ok(Decision::Cancelled),
            Decision::Answers { answers } => Ok(Decision::Answers {
                answers: question::vet(questions, answers)
                    .map_err(|e| HarnessError::Protocol(e.to_string()))?,
            }),
            Decision::Selected { .. } | Decision::Answered { .. } => Err(HarnessError::Protocol(
                "questions are answered with answers".to_owned(),
            )),
        };
    }
    match decision {
        Decision::Cancelled => Ok(Decision::Cancelled),
        Decision::Answered { .. } | Decision::Answers { .. } => Err(HarnessError::Protocol(
            "an approval cannot be answered with free text".to_owned(),
        )),
        Decision::Selected {
            option, message, ..
        } => {
            let chosen = offered.iter().find(|o| o.id == option).ok_or_else(|| {
                HarnessError::Protocol(format!(
                    "option `{option}` was not offered for this request"
                ))
            })?;
            Ok(Decision::Selected {
                option,
                effect: chosen.effect,
                message,
            })
        }
    }
}

/// One answer of a `ToolRequestUserInputResponse`: the picked labels, then
/// the typed text (Codex reads both from one list); empty when unanswered.
fn answer_values(reply: &Reply) -> Vec<&str> {
    match reply {
        Reply::Given { chosen, text, .. } => chosen
            .iter()
            .map(String::as_str)
            .chain(text.as_deref())
            .collect(),
        Reply::Unanswered { .. } | Reply::Unknown => Vec::new(),
    }
}

/// The questions of a `requestUserInput`, in full: options with their
/// descriptions, `isOther` as a typed answer, `isSecret` as a secret. A
/// question without options is answered with text.
pub(crate) fn user_input_questions(questions: &[Question]) -> Vec<question::Question> {
    questions
        .iter()
        .map(|q| {
            let options: Vec<QuestionOption> = q
                .options
                .iter()
                .flatten()
                .map(|o| QuestionOption {
                    label: o.label.clone(),
                    description: (!o.description.is_empty()).then(|| o.description.clone()),
                    preview: None,
                })
                .collect();
            let input = if options.is_empty() {
                QuestionInput::Text { multiline: false }
            } else {
                QuestionInput::Choice {
                    options,
                    multi_select: false,
                    other: q.is_other,
                }
            };
            question::Question {
                id: q.id.as_str().into(),
                header: q.header.as_str().into(),
                prompt: q.question.clone(),
                input,
                required: false,
                secret: q.is_secret,
                placeholder: None,
            }
        })
        .collect()
}

/// The questions of an async agent message (`AsyncUserInputQuestion`): they
/// carry no id, so each is keyed by its position (`1`, `2`, ...); a typed
/// answer is always accepted, one pick at most.
pub(crate) fn async_questions(questions: &[AsyncQuestion]) -> Vec<question::Question> {
    questions
        .iter()
        .enumerate()
        .map(|(i, q)| {
            let options: Vec<QuestionOption> = q
                .options
                .iter()
                .flatten()
                .map(|label| QuestionOption::new(label.clone()))
                .collect();
            question::Question {
                id: (i + 1).to_string().into(),
                header: compact_str::CompactString::default(),
                prompt: q.title.clone(),
                input: if options.is_empty() {
                    QuestionInput::Text { multiline: true }
                } else {
                    QuestionInput::Choice {
                        options,
                        multi_select: false,
                        other: true,
                    }
                },
                required: false,
                // Never secret: the answer comes back as an ordinary message.
                secret: false,
                placeholder: None,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selected(effect: DecisionEffect) -> Decision {
        Decision::Selected {
            option: "x".into(),
            effect,
            message: None,
        }
    }

    #[test]
    fn default_policy_table_matches_the_documented_mapping() {
        let p = ModePolicies::default();
        let ask = p.get(PermissionMode::Ask);
        assert_eq!(
            (ask.approval, ask.sandbox),
            (ApprovalPolicy::Untrusted, SandboxMode::ReadOnly)
        );
        let edits = p.get(PermissionMode::AcceptEdits);
        assert_eq!(
            (edits.approval, edits.sandbox),
            (ApprovalPolicy::OnRequest, SandboxMode::WorkspaceWrite)
        );
        let plan = p.get(PermissionMode::Plan);
        assert_eq!(
            (plan.approval, plan.sandbox),
            (ApprovalPolicy::Never, SandboxMode::ReadOnly)
        );
        assert!(!plan.network_access);
        let full = p.get(PermissionMode::FullAccess);
        assert_eq!(
            (full.approval, full.sandbox),
            (ApprovalPolicy::Never, SandboxMode::DangerFullAccess)
        );
        assert_eq!(full.sandbox_policy(), SandboxPolicy::DangerFullAccess);
        assert_eq!(
            ask.sandbox_policy(),
            SandboxPolicy::ReadOnly {
                network_access: false
            }
        );
    }

    #[test]
    fn command_and_file_change_decisions() {
        for kind in [ApprovalKind::Command, ApprovalKind::FileChange] {
            assert_eq!(
                kind.reply(&selected(DecisionEffect::AllowOnce)).unwrap(),
                json!({"decision": "accept"})
            );
            assert_eq!(
                kind.reply(&selected(DecisionEffect::AllowAlways)).unwrap(),
                json!({"decision": "acceptForSession"})
            );
            assert_eq!(
                kind.reply(&selected(DecisionEffect::DenyOnce)).unwrap(),
                json!({"decision": "decline"})
            );
            assert_eq!(
                kind.reply(&selected(DecisionEffect::DenyAlways)).unwrap(),
                json!({"decision": "decline"})
            );
            assert_eq!(
                kind.reply(&Decision::Cancelled).unwrap(),
                json!({"decision": "cancel"})
            );
            assert!(
                kind.reply(&Decision::Answered { text: "hi".into() })
                    .is_err()
            );
        }
    }

    #[test]
    fn legacy_decisions_use_review_decision_values() {
        let k = ApprovalKind::LegacyExec;
        assert_eq!(
            k.reply(&selected(DecisionEffect::AllowOnce)).unwrap(),
            json!({"decision": "approved"})
        );
        assert_eq!(
            k.reply(&selected(DecisionEffect::AllowAlways)).unwrap(),
            json!({"decision": "approved_for_session"})
        );
        assert_eq!(
            k.reply(&Decision::Cancelled).unwrap(),
            json!({"decision": "abort"})
        );
        assert_eq!(
            k.reply(&selected(DecisionEffect::DenyOnce)).unwrap(),
            json!({"decision": {"denied": {"rejection": "denied"}}})
        );
    }

    #[test]
    fn permissions_grant_echoes_the_requested_profile() {
        let requested = json!({"network": {"enabled": true}});
        let k = ApprovalKind::Permissions {
            requested: requested.clone(),
        };
        assert_eq!(
            k.reply(&selected(DecisionEffect::AllowOnce)).unwrap(),
            json!({"permissions": requested, "scope": "turn"})
        );
        assert_eq!(
            k.reply(&selected(DecisionEffect::AllowAlways)).unwrap(),
            json!({"permissions": requested, "scope": "session"})
        );
        assert_eq!(
            k.reply(&selected(DecisionEffect::DenyOnce)).unwrap(),
            json!({"permissions": {}, "scope": "turn"})
        );
    }

    #[test]
    fn mcp_tool_call_elicitation_actions() {
        let k = ApprovalKind::McpToolCall;
        assert_eq!(
            k.reply(&selected(DecisionEffect::AllowOnce)).unwrap(),
            json!({"action": "accept"})
        );
        assert_eq!(
            k.reply(&selected(DecisionEffect::DenyOnce)).unwrap(),
            json!({"action": "decline"})
        );
        assert_eq!(
            k.reply(&Decision::Cancelled).unwrap(),
            json!({"action": "cancel"})
        );
    }

    fn codex_question(id: &str, labels: &[&str], other: bool, secret: bool) -> Question {
        Question {
            id: id.into(),
            header: "Fixture".into(),
            question: format!("{id}?"),
            options: (!labels.is_empty()).then(|| {
                labels
                    .iter()
                    .map(|l| crate::protocol::server_requests::QuestionOption {
                        label: (*l).into(),
                        description: format!("about {l}"),
                    })
                    .collect()
            }),
            is_other: other,
            is_secret: secret,
        }
    }

    #[test]
    fn user_input_keeps_every_question_and_answers_in_the_recorded_shape() {
        use fleet_core::question::{Answer, Reply};
        let questions = user_input_questions(&[
            codex_question("schema", &["Strict", "Flexible"], true, false),
            codex_question("token", &[], false, true),
            codex_question("pick", &["A", "B"], false, false),
        ]);
        assert_eq!(questions.len(), 3, "no cap, nothing folded into text");
        assert_eq!(
            questions[0].options()[1].description.as_deref(),
            Some("about Flexible")
        );
        assert!(questions[0].takes_text() && !questions[2].takes_text());
        assert!(matches!(questions[1].input, QuestionInput::Text { .. }) && questions[1].secret);

        let k = ApprovalKind::UserInput {
            questions: questions.clone(),
        };
        assert_eq!(k.options(), vec![]);
        let answers = vec![
            Answer {
                question: "schema".into(),
                // "Other": typed instead of a pick.
                reply: Reply::text("but loose at the edges"),
            },
            Answer {
                question: "token".into(),
                reply: Reply::text("s3cr3t"),
            },
        ];
        let decision = resolve_decision(&k, &[], Decision::Answers { answers }).unwrap();
        assert_eq!(
            k.reply(&decision).unwrap(),
            json!({"answers": {
                "schema": {"answers": ["but loose at the edges"]},
                "token": {"answers": ["s3cr3t"]},
                "pick": {"answers": []}
            }})
        );
        assert_eq!(
            k.reply(&Decision::Cancelled).unwrap(),
            json!({"answers": {}})
        );
        assert_eq!(k.allows(&decision), None);
        // A legacy pick or text reaches the harness only as answers (the
        // daemon converts them); here they are refused.
        assert!(resolve_decision(&k, &[], Decision::Answered { text: "x".into() }).is_err());
        // Answers are checked against the questions.
        assert!(
            resolve_decision(
                &k,
                &[],
                Decision::Answers {
                    answers: vec![Answer {
                        question: "pick".into(),
                        reply: Reply::text("C"),
                    }]
                }
            )
            .is_err()
        );
    }

    #[test]
    fn async_questions_are_keyed_by_position_and_take_text() {
        let qs = async_questions(&[
            AsyncQuestion {
                title: "Ship today?".into(),
                options: Some(vec!["Yes".into(), "No".into()]),
            },
            AsyncQuestion {
                title: "Anything else?".into(),
                options: None,
            },
        ]);
        assert_eq!(qs[0].id, "1");
        assert_eq!(qs[1].id, "2");
        assert!(qs[0].takes_text() && !qs[0].multi_select());
        assert!(matches!(
            qs[1].input,
            QuestionInput::Text { multiline: true }
        ));
        // Never secret: the daemon sends the answer as an ordinary message,
        // which the transcript keeps and a handoff replays.
        assert!(qs.iter().all(|q| !q.secret));
    }

    #[test]
    fn decisions_resolve_to_the_offered_options_effect() {
        // Regression (Gate 2b #5): `{option: "deny", effect: AllowAlways}` used
        // to be honoured as allow-for-session.
        let kind = ApprovalKind::Command;
        let offered = kind.options();
        let spoof = Decision::Selected {
            option: "deny".into(),
            effect: DecisionEffect::AllowAlways,
            message: Some("because".into()),
        };
        let resolved = resolve_decision(&kind, &offered, spoof).unwrap();
        assert_eq!(
            resolved,
            Decision::Selected {
                option: "deny".into(),
                effect: DecisionEffect::DenyOnce,
                message: Some("because".into()),
            }
        );
        assert_eq!(
            kind.reply(&resolved).unwrap(),
            json!({"decision": "decline"})
        );
        assert_eq!(kind.allows(&resolved), Some(false));

        // The reverse: a real allow with a denying claim is still an allow.
        let resolved = resolve_decision(
            &kind,
            &offered,
            Decision::Selected {
                option: "allow_session".into(),
                effect: DecisionEffect::DenyAlways,
                message: None,
            },
        )
        .unwrap();
        assert_eq!(
            kind.reply(&resolved).unwrap(),
            json!({"decision": "acceptForSession"})
        );

        // An option that was never offered is refused outright (the MCP
        // approval has no session-wide option).
        let mcp = ApprovalKind::McpToolCall;
        assert!(matches!(
            resolve_decision(
                &mcp,
                &mcp.options(),
                Decision::Selected {
                    option: "allow_session".into(),
                    effect: DecisionEffect::AllowAlways,
                    message: None,
                }
            ),
            Err(HarnessError::Protocol(_))
        ));
        // Free text answers nothing here.
        assert!(
            resolve_decision(&kind, &offered, Decision::Answered { text: "x".into() }).is_err()
        );
        assert_eq!(
            resolve_decision(&kind, &offered, Decision::Cancelled).unwrap(),
            Decision::Cancelled
        );
    }
}
