use super::{Arc, CallerCheck, Instant, Poll, Value, Worker, WorkerError, json, timeout_at};
use fleet_protocol::extension::{EXCHANGE_LIMIT, MAX_STATE};
use fleet_store::{
    StoreError, WriteCmd,
    plugins::{self, ExtensionState},
};

pub(super) const CHECKLIST: &str = "checklist";
const _: () = assert!(MAX_STATE == plugins::MAX_EXTENSION_STATE);

pub(super) async fn edit(
    worker: &mut Worker,
    caller: &CallerCheck<'_>,
    key: &Value,
    request: &Value,
) -> Result<Value, WorkerError> {
    let target = caller.target;
    let deps = &caller.kernel.deps;
    let charge = caller.kernel.queue().state_buffers()?;
    let read_charge = Arc::clone(&charge);
    caller.check_until(target.deadline).await?;
    let old = timeout_at(
        target.deadline,
        deps.store.read(move |conn| {
            let _held = read_charge;
            plugins::extension_state(conn, target.id, CHECKLIST)
        }),
    )
    .await
    .map_err(|_| WorkerError::Busy)?
    .map_err(|_| WorkerError::StateUnreadable)?;
    let deadline = target.deadline.min(Instant::now() + EXCHANGE_LIMIT);
    let transfer = async {
        let open = json!({"op":"open","scope":key,"saved":true});
        let opened = worker.guarded(&open, Some(caller)).await?;
        if opened["ok"] != true {
            return Err(WorkerError::Refused(opened));
        }
        let result = exchange(worker, caller, key, request, old.as_ref()).await;
        if matches!(&result, Err(WorkerError::Refused(reply)) if reply["error"] == "trap") {
            return Err(WorkerError::StateNotSaved);
        }
        let trapped = matches!(&result, Ok((reply, _)) if reply["error"] == "trap");
        if !trapped && worker.end_cause().is_none() {
            let close = worker.exchange(&json!({"op":"close","scope":key})).await;
            if !matches!(close, Ok(reply) if reply["ok"] == true) {
                worker.stop_after_refusal();
                return Err(WorkerError::StateNotSaved);
            }
        }
        result
    };
    let (reply, data) = timeout_at(deadline, transfer).await.map_err(|_| {
        worker.stop_after_refusal();
        WorkerError::Ended {
            cause: super::End::TimeLimit,
            may_have_run: true,
        }
    })??;
    let Some(data) = data else {
        return Ok(reply);
    };
    if old.as_ref().is_some_and(|row| row.data == data) {
        return Ok(reply);
    }
    let revision = old.map_or(0, |row| row.revision);
    let command = WriteCmd::SaveExtensionState(
        target.id,
        CHECKLIST.to_owned(),
        ExtensionState { revision, data },
    );
    let credentials = Arc::clone(&deps.credentials);
    let retired = caller.scope.retired.clone();
    let cancelled = caller.ctx.cancel.clone();
    let shutdown = deps.shutdown.clone();
    let epoch = credentials.authority_generation();
    caller
        .run(|_| Poll::Ready(()))
        .await
        .map_err(|_| WorkerError::StateNotSaved)?;
    deps.store
        .write_if(command, move || {
            let _held = &charge;
            !retired.is_cancelled()
                && !cancelled.is_cancelled()
                && !shutdown.is_cancelled()
                && credentials.authority_settled(epoch)
                && Instant::now() < target.deadline
        })
        .await
        .map_err(|error| match error {
            StoreError::GuardRefused
            | StoreError::Constraint(_)
            | StoreError::DiskFull(_)
            | StoreError::Full
            | StoreError::CommitFailed(_) => WorkerError::StateNotSaved,
            _ => WorkerError::Ended {
                cause: super::End::Unsupervised,
                may_have_run: true,
            },
        })?;
    Ok(reply)
}

async fn exchange(
    worker: &mut Worker,
    caller: &CallerCheck<'_>,
    key: &Value,
    request: &Value,
    old: Option<&ExtensionState>,
) -> Result<(Value, Option<Vec<u8>>), WorkerError> {
    if let Some(old) = old {
        worker.restore(key, caller, &old.data).await?;
    }
    #[cfg(test)]
    {
        worker.pause = Some(caller.target.id);
    }
    let reply = worker.guarded(request, Some(caller)).await?;
    let tool = &reply["output"]["tool"];
    let data = if tool["Ok"].is_string()
        && tool.as_object().is_some_and(|object| object.len() == 1)
        && reply["output"]
            .as_object()
            .is_some_and(|object| object.len() == 1)
    {
        Some(worker.snapshot(key, caller).await?)
    } else {
        None
    };
    Ok((reply, data))
}
