use std::panic::AssertUnwindSafe;

use fleet_protocol::request::{ExtensionAction as Action, RunExtension};
use fleet_protocol::response::{ExtensionOutcome as Outcome, ExtensionTool};
use futures::FutureExt as _;

use super::REFUSED;
use super::{
    Arc, CallerCheck, Context, ErrorCode, Instant, Kernel, Package, Poll, ReleaseGate, RequestCtx,
    Scope, Target, Value, WorkerError, json,
};
use crate::error::UnsentCause;

impl Kernel {
    pub(crate) async fn run_extension(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        request: RunExtension,
        received: Option<Instant>,
    ) -> (Outcome, Audit) {
        let (phase, fallback) = match request.action {
            Action::List => ("list", Outcome::Unavailable),
            Action::Panel { .. } => ("panel", Outcome::Unavailable),
            Action::Press { .. } => ("press", Outcome::Unknown),
            Action::Tools { .. } => ("tools", Outcome::Unavailable),
            Action::Call { .. } => ("call", Outcome::Unknown),
        };
        let mut audit = Audit {
            caller: if ctx.native_extension.is_some() {
                "native"
            } else {
                ctx.caller.kind()
            },
            target: None,
            scope: None,
            phase,
            result: "abandoned",
        };
        let outcome = match received {
            None => Outcome::Busy,
            Some(time) => AssertUnwindSafe(self.extension_reply(ctx, request, time, &mut audit))
                .catch_unwind()
                .await
                .unwrap_or(fallback),
        };
        (outcome, audit)
    }

    async fn extension_reply(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        request: RunExtension,
        received: Instant,
        audit: &mut Audit,
    ) -> Outcome {
        let list = matches!(request.action, Action::List);
        let (name, tool, args) = match request.action {
            Action::List => (String::new(), None, json!({})),
            Action::Panel { ref extension, .. } | Action::Press { ref extension, .. } => {
                if !ctx.is_direct_person()
                    || !ctx.direct_proof
                    || extension != super::state::CHECKLIST
                {
                    return REFUSED;
                }
                let Some(id) = request.session else {
                    return Outcome::MissingSession;
                };
                let ms = ctx.meta.deadline_ms.unwrap_or(5000).min(5000);
                let press = matches!(request.action, Action::Press { .. });
                let deadline = received + std::time::Duration::from_millis(ms);
                let target = Target {
                    id,
                    deadline,
                    explain: false,
                    binding: None,
                };
                let stopped = tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => Outcome::Unavailable,
                    () = self.deps.shutdown.cancelled() => Outcome::Unavailable,
                    () = tokio::time::sleep_until(deadline) => Outcome::Busy,
                    result = self.run_panel(ctx, target, request.action, audit) => return result.unwrap_or_else(std::convert::identity),
                };
                return if press { Outcome::Unknown } else { stopped };
            }
            Action::Tools { extension } => (extension, None, json!({})),
            Action::Call {
                extension,
                tool,
                arguments,
            } => (extension, Some(tool), Value::Object(arguments)),
        };
        let temporary = name != super::state::CHECKLIST;
        let target = self
            .extension_target_at(ctx, request.session, received, tool.is_none())
            .await;
        let reason = Arc::<std::sync::atomic::AtomicBool>::default();
        let ctx = &RequestCtx {
            outside_input_refusal: tool.as_ref().map(|_| Arc::clone(&reason)),
            ..ctx.clone()
        };
        let mut read = async |id: &str, tool| {
            let target = *target.as_ref().map_err(Clone::clone)?;
            if !super::PINS.iter().any(|pin| pin.0 == id) {
                return Err(REFUSED);
            }
            self.admit_package(ctx, target, id, tool, &args, Self::pinned)
                .await
                .inspect(|package| {
                    audit.target = Some(target);
                    audit.scope = match package {
                        Package::Absent => audit.scope.take(),
                        Package::Tools(_, scope) => Some(scope.clone()),
                        Package::Call(call) => Some(call.scope.clone()),
                    };
                })
                .map_err(|error| match (error.code, error.unsent_cause) {
                    // Only a daemon stop or a closed connection cancels. Neither is a refusal.
                    (ErrorCode::Unauthorized, _) if ctx.cancel.is_cancelled() => {
                        Outcome::Unavailable
                    }
                    (ErrorCode::Unauthorized, _) => REFUSED,
                    (ErrorCode::InvalidRequest, _) => Outcome::InvalidInput,
                    (ErrorCode::ResourceExhausted, Some(UnsentCause::Busy)) => Outcome::SessionBusy,
                    (ErrorCode::ResourceExhausted, _) => Outcome::Busy,
                    _ => Outcome::Unavailable,
                })
        };
        if list {
            let mut extensions = Vec::new();
            for (id, _) in super::PINS {
                match read(id, None).await {
                    Ok(Package::Tools(..)) => extensions.push(id.to_owned()),
                    Ok(_) => (),
                    Err(error) => return error,
                }
            }
            return Outcome::Extensions {
                temporary: extensions != [super::state::CHECKLIST],
                extensions,
            };
        }
        let mut outcome = match read(&name, tool).await {
            Err(outcome) => outcome,
            Ok(Package::Absent) => REFUSED,
            Ok(Package::Tools(tools, _)) => Outcome::Tools {
                tools: tools
                    .into_iter()
                    .map(|tool| ExtensionTool {
                        name: tool.name,
                        description: tool.description,
                        input_schema: tool.input_schema,
                    })
                    .collect(),
                temporary,
            },
            Ok(Package::Call(call)) => match self.extension_workers().await {
                Ok(pool) => match pool.invoke(self, ctx, *call).await {
                    Err(WorkerError::Denied {
                        may_have_run: false,
                    }) if ctx.cancel.is_cancelled() => Outcome::Unavailable,
                    Ok(value) => reply(value, temporary),
                    Err(error) => failure(&error),
                },
                Err(error) => failure(&error),
            },
        };
        if let Outcome::Refused { outside_input } = &mut outcome
            && let Ok(target) = target
            && reason.load(super::Ordering::Relaxed)
        {
            *outside_input = true;
            audit.target = Some(target);
        }
        outcome
    }
}

pub(crate) struct Audit {
    caller: &'static str,
    pub(super) target: Option<Target>,
    pub(super) scope: Option<Arc<Scope>>,
    phase: &'static str,
    result: &'static str,
}

impl Audit {
    #[cfg(test)]
    pub(crate) async fn partial(&self) {
        if let Some(target) = self.target {
            super::tests::socket::PARTIAL.pause(target.id).await;
        }
    }

    pub(crate) async fn release<T>(
        &self,
        kernel: &Kernel,
        ctx: &RequestCtx,
        outcome: &Outcome,
        stop: &tokio_util::sync::CancellationToken,
        mut write: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> Result<T, Outcome> {
        let call = match outcome {
            Outcome::Pressed
            | Outcome::PanelChanged
            | Outcome::Result { .. }
            | Outcome::StateTooLarge
            | Outcome::StateNotSaved => true,
            Outcome::Panel { .. } | Outcome::Tools { .. } | Outcome::Extensions { .. } => false,
            Outcome::Refused { outside_input } if *outside_input => false,
            _ => return Ok(std::future::poll_fn(write).await),
        };
        let mut target = self
            .target
            .ok_or(if call { Outcome::NotReleased } else { REFUSED })?;
        target.explain = matches!(outcome, Outcome::Refused { .. });
        let empty = ReleaseGate::default();
        let scope = self.scope.as_deref().map_or(&empty, |scope| &scope.release);
        let check = CallerCheck {
            kernel,
            ctx,
            target,
            scope,
        };
        #[cfg(test)]
        let mut pause = Some(Box::pin(super::tests::socket::FIRST_BYTE.pause(target.id)));
        let release = check.run(|cx| {
            #[cfg(test)]
            if let Some(wait) = pause.as_mut() {
                std::task::ready!(wait.as_mut().poll(cx));
                pause = None;
            }
            write(cx)
        });
        tokio::select! {
            biased;
            () = stop.cancelled() => Err(WorkerError::Busy),
            result = release => result,
        }
        .map_err(|error| {
            if call {
                Outcome::NotReleased
            } else if target.explain {
                REFUSED
            } else {
                failure(&error)
            }
        })
    }

    pub(crate) fn delivered(mut self, outcome: &Outcome) {
        self.result = match outcome {
            Outcome::PanelChanged => "changed",
            Outcome::Result { is_error: true, .. }
            | Outcome::StateTooLarge
            | Outcome::StateNotSaved => "tool_error",
            Outcome::Panel { .. }
            | Outcome::Pressed
            | Outcome::Result { .. }
            | Outcome::Tools { .. }
            | Outcome::Extensions { .. } => "success",
            Outcome::Refused { .. } | Outcome::MissingSession | Outcome::SessionOverride => {
                "refused"
            }
            Outcome::Unknown | Outcome::ReplyBusy => "unknown",
            Outcome::Busy | Outcome::SessionBusy => "busy",
            Outcome::InvalidInput => "invalid",
            _ => "unavailable",
        };
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        let session = self.target.map(|target| tracing::field::display(target.id));
        tracing::info!(target: "fleet::audit", caller = self.caller, session, phase = self.phase, result = self.result, "run_extension");
        #[cfg(test)]
        if let Some(target) = self.target {
            super::tests::socket::RECORDED.signal(target.id);
        }
    }
}

pub(super) fn failure(reason: &WorkerError) -> Outcome {
    match reason {
        WorkerError::StateUnreadable => Outcome::StateUnreadable,
        WorkerError::StateNotSaved => Outcome::StateNotSaved,
        WorkerError::StateTooLarge => Outcome::StateTooLarge,
        WorkerError::InvalidInput => Outcome::InvalidInput,
        WorkerError::Busy => Outcome::Busy,
        WorkerError::ReplyBusy => Outcome::ReplyBusy,
        WorkerError::EarlierWorker => Outcome::EarlierWorker,
        WorkerError::Start => Outcome::StartFailed,
        WorkerError::Refused(reply) => match reply["error"].as_str() {
            Some("compile" | "contract" | "import" | "instantiate" | "capacity") => {
                Outcome::ComponentRefused
            }
            Some("engine") => Outcome::StartFailed,
            _ => Outcome::Unavailable,
        },
        WorkerError::Denied { may_have_run } if !may_have_run => REFUSED,
        WorkerError::Ended { may_have_run, .. } if !may_have_run => Outcome::Unavailable,
        _ => Outcome::Unknown,
    }
}

pub(super) fn reply(mut reply: Value, temporary: bool) -> Outcome {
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
        temporary,
    }
}
