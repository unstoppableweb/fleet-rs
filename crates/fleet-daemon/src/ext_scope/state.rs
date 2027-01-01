use super::{Arc, CallerCheck, Instant, Ordering, Value, Worker, WorkerError, json, timeout_at};
use data_encoding::HEXLOWER;
use fleet_protocol::extension::{EXCHANGE_LIMIT, MAX_STATE};
use fleet_store::{
    StoreError, WriteCmd,
    plugins::{self, ExtensionState},
};

pub(super) const CHECKLIST: &str = "checklist";
const INITIAL: &[u8] = b"0";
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
    let caller = &CallerCheck {
        target: super::Target { deadline, ..target },
        ..*caller
    };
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
    let (mut reply, data) = transfer.await?;
    #[cfg(test)]
    super::tests::AFTER_REPLY.pause(target.id).await;
    if Instant::now() >= deadline {
        return Err(WorkerError::StateNotSaved);
    }
    if target.binding.is_none() {
        reply["version"] = match old {
            None => "new".into(),
            Some(row) => {
                let mark = row.id.ok_or(WorkerError::StateUnreadable)?;
                format!("{}:{}", HEXLOWER.encode(&mark), row.revision).into()
            }
        };
        return Ok(reply);
    }
    let Some(data) = data else {
        return Ok(reply);
    };
    if old.as_ref().map_or(INITIAL, |row| row.data.as_slice()) == data {
        return Ok(reply);
    }
    let mut state = old.unwrap_or_default();
    state.data = data;
    let command = WriteCmd::SaveExtensionState(target.id, CHECKLIST.to_owned(), state);
    let _lists = timeout_at(deadline, deps.plugins.list_lock.lock())
        .await
        .map_err(|_| WorkerError::StateNotSaved)?;
    let credentials = Arc::clone(&deps.credentials);
    let retired = caller.scope.retired.clone();
    let cancelled = caller.ctx.cancel.clone();
    let shutdown = deps.shutdown.clone();
    let epoch = credentials.authority_generation();
    caller
        .check_until(deadline)
        .await
        .map_err(|_| WorkerError::StateNotSaved)?;
    #[cfg(test)]
    super::tests::BEFORE_WRITE.pause(target.id).await;
    let clash = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let moved = Arc::clone(&clash);
    deps.store
        .write_if(command, move || {
            let _held = &charge;
            let settled = credentials.authority_settled(epoch);
            moved.store(!settled, Ordering::Relaxed);
            !retired.is_cancelled()
                && !cancelled.is_cancelled()
                && !shutdown.is_cancelled()
                && settled
                && Instant::now() < deadline
        })
        .await
        .inspect_err(|_| {
            if clash.load(Ordering::Relaxed) {
                static CLASHES: super::AtomicU64 = super::AtomicU64::new(0);
                let count = CLASHES.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(count, "extension save refused after authority change");
            }
        })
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
    let data = if caller.target.binding.is_some()
        && tool["Ok"].is_string()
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
