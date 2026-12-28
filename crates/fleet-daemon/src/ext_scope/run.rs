use fleet_protocol::request::{ExtensionAction as Action, RunExtension};
use fleet_protocol::response::{ExtensionOutcome as Outcome, ExtensionTool};

use super::{Arc, ErrorCode, Instant, Kernel, Package, RequestCtx, Value, WorkerError, json};
use crate::error::UnsentCause;

impl Kernel {
    pub(crate) async fn run_extension(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        request: RunExtension,
        received: Instant,
    ) -> (Outcome, Audit) {
        let list = matches!(request.action, Action::List);
        let (phase, name, tool, args) = match request.action {
            Action::List => ("list", "probe".into(), None, json!({})),
            Action::Tools { extension } => ("tools", extension, None, json!({})),
            Action::Call {
                extension,
                tool,
                arguments,
            } => ("call", extension, Some(tool), Value::Object(arguments)),
        };
        let mut audit = Audit {
            caller: ctx.caller.kind(),
            session: None,
            phase,
            result: "abandoned",
        };
        let target = self
            .extension_target_at(ctx, request.session, received, tool.is_none())
            .await;
        let read = match target {
            Err(outcome) => Err(outcome),
            Ok(_) if name != "probe" => Err(Outcome::Refused),
            Ok(target) => self
                .admit_package(ctx, target, &name, tool, &args, Self::pinned)
                .await
                .inspect(|_| audit.session = Some(target.id))
                .map_err(|error| match (error.code, error.unsent_cause) {
                    (ErrorCode::Unauthorized, _) => Outcome::Refused,
                    (ErrorCode::InvalidRequest, _) => Outcome::InvalidInput,
                    (ErrorCode::ResourceExhausted, Some(UnsentCause::Busy)) => Outcome::SessionBusy,
                    (ErrorCode::ResourceExhausted, _) => Outcome::Busy,
                    _ => Outcome::Unavailable,
                }),
        };
        let outcome = match read {
            Err(outcome) => outcome,
            Ok(package) if list => Outcome::Extensions {
                extensions: matches!(package, Package::Tools(_))
                    .then_some(name)
                    .into_iter()
                    .collect(),
                temporary: true,
            },
            Ok(Package::Absent) => Outcome::Refused,
            Ok(Package::Tools(tools)) => Outcome::Tools {
                tools: tools
                    .into_iter()
                    .map(|tool| ExtensionTool {
                        name: tool.name,
                        description: tool.description,
                        input_schema: tool.input_schema,
                    })
                    .collect(),
                temporary: true,
            },
            Ok(Package::Call(call)) => match self.extension_workers().await {
                Ok(pool) => pool
                    .invoke(self, ctx, call)
                    .await
                    .map_or_else(|error| failure(&error), reply),
                Err(error) => failure(&error),
            },
        };
        (outcome, audit)
    }
}

pub(crate) struct Audit {
    caller: &'static str,
    session: Option<fleet_core::SessionId>,
    phase: &'static str,
    result: &'static str,
}

impl Audit {
    pub(crate) fn delivered(mut self, outcome: &Outcome) {
        self.result = match outcome {
            Outcome::Result { is_error: true, .. } => "tool_error",
            Outcome::Result { .. } | Outcome::Tools { .. } | Outcome::Extensions { .. } => {
                "success"
            }
            Outcome::Refused | Outcome::MissingSession | Outcome::SessionOverride => "refused",
            Outcome::Unknown | Outcome::ReplyBusy => "unknown",
            Outcome::Busy | Outcome::SessionBusy => "busy",
            Outcome::InvalidInput => "invalid",
            _ => "unavailable",
        };
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        let session = self.session.map(tracing::field::display);
        tracing::info!(target: "fleet::audit", caller = self.caller, session, phase = self.phase, result = self.result, "run_extension");
    }
}

pub(super) fn failure(reason: &WorkerError) -> Outcome {
    match reason {
        WorkerError::InvalidInput => Outcome::InvalidInput,
        WorkerError::Busy => Outcome::Busy,
        WorkerError::ReplyBusy => Outcome::ReplyBusy,
        WorkerError::EarlierWorker => Outcome::EarlierWorker,
        WorkerError::Start => Outcome::StartFailed,
        WorkerError::Refused(reply) => match reply["error"].as_str() {
            Some("compile" | "contract" | "import" | "instantiate") => Outcome::ComponentRefused,
            Some("capacity") => Outcome::Busy,
            Some("engine") => Outcome::StartFailed,
            _ => Outcome::Unavailable,
        },
        WorkerError::Denied { may_have_run } if !may_have_run => Outcome::Refused,
        WorkerError::Ended { may_have_run, .. } if !may_have_run => Outcome::Unavailable,
        _ => Outcome::Unknown,
    }
}

pub(super) fn reply(mut reply: Value) -> Outcome {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Output {
        Tool(Result<String, String>),
    }
    let text = match reply["error"].as_str() {
        Some("trap") => Err("Extension tool trapped.".to_owned()),
        Some("output") => Err("Extension reply too large.".to_owned()),
        _ => match serde_json::from_value::<Output>(reply["output"].take()) {
            Ok(Output::Tool(text)) => text,
            Err(_) => return Outcome::Unknown,
        },
    };
    Outcome::Result {
        is_error: text.is_err(),
        text: text.unwrap_or_else(std::convert::identity),
        temporary: true,
    }
}
