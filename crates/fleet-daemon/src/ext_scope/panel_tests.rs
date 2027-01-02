use super::*;
use ExtensionOutcome::{PanelChanged, Pressed, StateNotSaved, StateTooLarge};
use fleet_core::plugins::{ApprovalAction, ApprovalKey, ApprovalScope};

#[test]
fn panel_tab_accepts_additions_only_on_the_wire() {
    use fleet_plugins::{FileMap, RelPath, validate_extension};
    let mut files = FileMap::new();
    files.insert(
        RelPath::new("extension.wasm").unwrap(),
        Bytes::copy_from_slice(&COMPONENT),
    );
    let tab = "api='0.1'\ngrants=['ui.session_panel']\n[[tabs]]\nid='main'\ntitle='List'";
    for extra in ["", "\nfuture=true"] {
        files.insert(
            RelPath::new("fleet-extension.toml").unwrap(),
            format!("{tab}{extra}").into(),
        );
        assert_eq!(
            validate_extension(&files, "checklist").is_ok(),
            extra.is_empty()
        );
    }
    let panel = json!({"kind":"panel","tab":"main","version":"1","nodes":[],
        "tabs":[{"id":"main","title":"List","future":true}]});
    for codec in CODECS {
        let frame = fleet_protocol::Frame::encode_message(codec, &panel).unwrap();
        let ExtensionOutcome::Panel { tabs, .. } = frame.decode_message().unwrap() else {
            panic!()
        };
        assert_eq!(tabs[0].title, "List");
    }
}

#[test]
fn panel_worker_failures_are_not_bad_content() {
    use crate::ext_scope::panel::read_failure;
    assert_eq!(
        read_failure(&WorkerError::Start),
        ExtensionOutcome::StartFailed
    );
    for cause in [End::TimeLimit, End::MemoryLimit] {
        for may_have_run in [false, true] {
            assert_eq!(
                read_failure(&WorkerError::Ended {
                    cause,
                    may_have_run
                }),
                ExtensionOutcome::Unavailable
            );
        }
    }
}

#[tokio::test]
async fn panel_restore_trap_is_invalid_content() {
    let rig = &press_rig().await;
    assert_eq!(rig.run(&person(), button(rig).await).await, Pressed);
    let ctx = rig.ctx();
    let mut call = rig
        .kernel
        .admit_fixture(&ctx, "checklist", "add", &json!({}))
        .await
        .unwrap();
    let source = include_str!("../../../fleet-ext-host/fixtures/state.wat")
        .replace("(memory.copy", "unreachable (memory.copy");
    call.component = wat::parse_str(source).unwrap().into();
    call.operation = json!({"op":"render", "tab":"main"});
    let workers = crate::ext_worker::tests::built();
    let error = workers.invoke(&rig.kernel, &ctx, call).await.unwrap_err();
    assert!(matches!(&error, WorkerError::Refused(reply) if reply["error"] == "trap"));
    assert_eq!(
        crate::ext_scope::panel::read_failure(&error),
        ExtensionOutcome::InvalidPanel
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn panel_waits_for_selection_before_the_first_byte() {
    use ExtensionOutcome::{Busy, NotReleased};
    let rig = &press_rig().await;
    let ctx = person();
    let lock = rig.kernel.deps.plugins.selection_lock();
    let stop = CancellationToken::new();
    for (press, expire) in [(false, false), (true, false), (false, true), (true, true)] {
        let action = if press { button(rig).await } else { panel() };
        let request = RunExtension {
            session: Some(rig.id),
            action,
        };
        let (answer, audit) = rig
            .kernel
            .run_extension(&ctx, request, Some(Instant::now()))
            .await;
        assert_eq!(answer == Pressed, press);
        assert_eq!(matches!(answer, ExtensionOutcome::Panel { .. }), !press);
        let mut first = true;
        let mut reply = std::pin::pin!(audit.release(&rig.kernel, &ctx, &answer, &stop, |_| {
            assert!(lock.try_lock().is_err());
            if std::mem::take(&mut first) {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }));
        assert!(futures::poll!(&mut reply).is_pending());
        let guard = lock.try_lock().unwrap();
        assert!(futures::poll!(&mut reply).is_pending());
        if expire {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(6)).await;
            assert_eq!(reply.await, Err(if press { NotReleased } else { Busy }));
            tokio::time::resume();
        } else {
            drop(guard);
            assert_eq!(reply.await, Ok(()));
        }
    }
    assert_eq!(saved(rig).await, Some((2, vec![b'2'])));
    let request = RunExtension {
        session: Some(rig.id),
        action: panel(),
    };
    let (answer, audit) = rig
        .kernel
        .run_extension(&ctx, request, Some(Instant::now()))
        .await;
    assert!(matches!(answer, ExtensionOutcome::Panel { .. }));
    let guard = lock.lock().await;
    let patch = json!({"extensions":[{"op":"disable","id":"checklist"}]});
    let mut revoke = Box::pin(rig.kernel.deps.plugins.change_session_selection(
        rig.id,
        crate::plugins::Target::for_kind(HarnessKind::Claude),
        SelectionChange::Patch(from_value(patch).unwrap()),
    ));
    assert!(futures::poll!(&mut revoke).is_pending());
    let mut reply = Box::pin(audit.release(&rig.kernel, &ctx, &answer, &stop, |_| Poll::Ready(())));
    assert!(futures::poll!(&mut reply).is_pending());
    drop(guard);
    assert!(revoke.await.unwrap().1);
    assert_eq!(reply.await, Err(REFUSED));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_press_waits_for_selection_after_commit() {
    check_saved_press(false).await;
    check_saved_press(true).await;
}

async fn check_saved_press(expire: bool) {
    let rig = &press_rig().await;
    let ctx = person();
    let (accepted, commit) = ACCEPTED.arm(rig.id);
    let (session, action) = (Some(rig.id), button(rig).await);
    // A late start keeps the request limit away, so only the final check can expire.
    let start = Some(Instant::now() + Duration::from_secs(3600));
    let run = rig
        .kernel
        .run_extension(&ctx, RunExtension { session, action }, start);
    let mut press = std::pin::pin!(futures::FutureExt::map(run, |(outcome, _)| outcome));
    tokio::select! { done = &mut press => panic!("{done:?}"), ready = accepted => ready.unwrap() }
    let (checking, resume) = CALLER_READ.arm(rig.id);
    commit.send(()).unwrap();
    tokio::select! { done = &mut press => panic!("{done:?}"), ready = checking => ready.unwrap() }
    assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
    let guard = rig.kernel.deps.plugins.selection_lock().lock_owned().await;
    resume.send(()).unwrap();
    assert!(futures::poll!(&mut press).is_pending());
    if expire {
        tokio::time::pause();
        tokio::time::advance(fleet_protocol::extension::EXCHANGE_LIMIT).await;
        assert_eq!(press.await, ExtensionOutcome::ReplyBusy);
        tokio::time::resume();
        drop(guard);
        assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
    } else {
        drop(guard);
        assert_eq!(press.await, Pressed);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn panel_event_identifies_the_project() {
    let rig = &Fixture::new(HarnessKind::Claude).await;
    let (project, worktree) = rig.project().await;
    rig.create(
        HarnessKind::Claude,
        PermissionMode::FullAccess,
        Some(worktree),
    )
    .await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    rig.kernel
        .queue()
        .workers
        .set(crate::ext_worker::tests::built())
        .unwrap();
    let mut sub = watch_panel(rig);
    assert_eq!(rig.run(&person(), button(rig).await).await, Pressed);
    loop {
        let Some(crate::bus::Delivery::Event(event)) = bounded(sub.next()).await else {
            panic!()
        };
        if let fleet_protocol::EventBody::SessionPanelChanged {
            session,
            project: actual,
        } = *event.body
        {
            assert_eq!((session, actual), (rig.id, Some(project)));
            break;
        }
    }
    rig.kernel.shutdown().await;
}

async fn button(rig: &Fixture) -> ExtensionAction {
    let ExtensionOutcome::Panel { tab, version, .. } = rig.run(&person(), panel()).await else {
        panic!("expected a panel");
    };
    ExtensionAction::Press {
        extension: "checklist".into(),
        tab,
        handle: 7,
        version,
    }
}

async fn saved(rig: &Fixture) -> Option<(i64, Vec<u8>)> {
    let id = rig.id;
    rig.kernel
        .deps
        .store
        .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
        .await
        .unwrap()
        .map(|row| (row.revision, row.data))
}

async fn press_rig() -> Fixture {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let workers = crate::ext_worker::tests::built();
    rig.kernel.queue().workers.set(workers).unwrap();
    rig
}

#[tokio::test]
async fn press_after_restart_and_lost_reply_changes_one_row() {
    let mut rig = press_rig().await;
    assert_eq!(rig.run(&person(), button(&rig).await).await, Pressed);
    let action = button(&rig).await;
    rig.kernel.shutdown().await;
    rig.kernel = test_support::open(
        Paths::new(rig.dir.path().join("home")),
        DaemonConfig::default(),
        DriverRegistry::new().with(rig.driver.clone()),
        fleet_proc::Supervisor::new(),
    )
    .await
    .unwrap();
    let workers = crate::ext_worker::tests::built();
    rig.kernel.queue().workers.set(workers).unwrap();
    let _lost = rig.run(&person(), action.clone()).await;
    assert_eq!(rig.run(&person(), action).await, PanelChanged);
    assert_eq!(saved(&rig).await, Some((2, vec![b'2'])));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn press_and_tool_compare_the_version_in_dispatch_order() {
    for first in ["tool", "press", "two presses"] {
        let rig = &press_rig().await;
        let action = button(rig).await;
        let calls = Calls::with_workers(rig.kernel.extension_workers().await.unwrap().clone());
        let edit = async |tool: bool| {
            if !tool {
                return rig.run(&person(), action.clone()).await;
            }
            saved_edit(&calls, rig, json!({})).await.unwrap();
            Pressed
        };
        let (reached, release) = AFTER_REPLY.arm(rig.id);
        let start = edit(first == "tool");
        let next = async {
            bounded(reached).await.unwrap();
            let (waiting, _) = QUEUED.arm(rig.id);
            let mut second = Box::pin(edit(first == "press"));
            tokio::select! {
                event = waiting => event.unwrap(),
                _ = &mut second => panic!("second edit passed the first"),
            }
            release.send(()).unwrap();
            second.await
        };
        let (one, two) = tokio::join!(start, next);
        assert_eq!(one, Pressed);
        if first == "press" {
            assert_eq!(two, Pressed);
            assert_eq!(saved(rig).await, Some((2, vec![b'2'])));
        } else {
            assert_eq!(two, PanelChanged);
            assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn press_saves_after_mark_seen() {
    approval_during_press(ApprovalAction::Seen, Pressed).await;
}

#[tokio::test]
async fn press_refuses_after_approval_removal() {
    approval_during_press(ApprovalAction::Disable, ExtensionOutcome::NotReleased).await;
}

async fn approval_during_press(action: ApprovalAction, expected: ExtensionOutcome) {
    let lab = ready().await;
    let rig = &lab.rig;
    let mut wire = lab.person(Codec::Json, ClientKind::Gui).await;
    let record = rig.record().await;
    assert!(!record.selection.extensions[0].stamp.seen);
    let key = ApprovalKey {
        scope: ApprovalScope::Session(rig.id),
        id: "checklist".into(),
        generation: record.generation,
    };
    let request = RunExtension {
        session: Some(rig.id),
        action: button(rig).await,
    };
    let outcome = pending(&lab, &mut wire, &AFTER_REPLY, request, async |rig| {
        let plugins = &rig.kernel.deps.plugins;
        plugins.edit_approval(key, action).await.unwrap();
    })
    .await;
    assert_eq!(outcome, expected);
    let saved_row = (expected == Pressed).then_some((1, vec![b'1']));
    assert_eq!(saved(rig).await, saved_row);
    lab.finish().await;
}

#[tokio::test]
async fn press_rechecks_approval_and_selection_before_save_and_reply() {
    for (gate, revision) in [(&*AFTER_REPLY, 1), (&*FIRST_BYTE, 2)] {
        let lab = ready().await;
        let rig = &lab.rig;
        let mut wire = lab.person(Codec::Json, ClientKind::Gui).await;
        let session = Some(rig.id);
        assert_eq!(wire.request(session, button(rig).await).await, Pressed);
        let request = RunExtension {
            session,
            action: button(rig).await,
        };
        let outcome = pending(&lab, &mut wire, gate, request, async |rig| {
            rig.change(json!({"extensions":[{"op":"disable","id":"checklist"}]}))
                .await;
        })
        .await;
        assert_eq!(outcome, ExtensionOutcome::NotReleased);
        assert_eq!(
            saved(rig).await,
            Some((revision, revision.to_string().into_bytes()))
        );
        lab.finish().await;
    }
}

#[tokio::test]
async fn press_cancellation_and_writer_guard_order_the_save() {
    let lab = ready().await;
    let rig = &lab.rig;
    let ctx = person();
    let action = button(rig).await;
    let (waiting, resume) = AT_WRITER.arm(rig.id);
    let mut press = Box::pin(rig.run(&ctx, action.clone()));
    tokio::select! {
        reached = waiting => reached.unwrap(),
        _ = &mut press => panic!("press did not reach the writer"),
    }
    ctx.cancel.cancel();
    assert_eq!(press.await, ExtensionOutcome::Unknown);
    let deps = &rig.kernel.deps;
    drop(deps.plugins.list_lock.lock().await);
    drop(deps.plugins.selection_lock().lock().await);
    resume.send(()).unwrap();
    deps.store.flush().await.unwrap();
    assert_eq!(saved(rig).await, None);
    assert_eq!(rig.run(&person(), action).await, Pressed);
    assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
    lab.finish().await;
}

#[tokio::test]
async fn press_keeps_both_locks_until_the_accepted_save_commits() {
    let rig = &press_rig().await;
    let ctx = person();
    let action = button(rig).await;
    let (accepted, commit) = ACCEPTED.arm(rig.id);
    let mut events = watch_panel(rig);
    let (withdrawn, _) = WITHDRAWN.arm(rig.id);
    let mut press = Box::pin(rig.run(&ctx, action));
    tokio::select! {
        reached = accepted => reached.unwrap(),
        _ = &mut press => panic!("press ended before acceptance"),
    }
    ctx.cancel.cancel();
    assert_eq!(press.await, ExtensionOutcome::Unknown);
    withdrawn.await.unwrap();
    let plugins = &rig.kernel.deps.plugins;
    assert!(plugins.list_lock.try_lock().is_err());
    assert!(plugins.selection_lock().try_lock().is_err());
    let patch = json!({"extensions":[{"op":"disable","id":"checklist"}]});
    let mut revoke = Box::pin(plugins.change_session_selection(
        rig.id,
        crate::plugins::Target::for_kind(HarnessKind::Claude),
        SelectionChange::Patch(from_value(patch).unwrap()),
    ));
    assert!(futures::poll!(&mut revoke).is_pending());
    fs::write(rig.dir.path().join("checklist/README.md"), "new root").unwrap();
    let mut update = Box::pin(plugins.update("checklist"));
    tokio::select! {
        () = plugins.updating_catalog.notified() => {}
        _ = &mut update => panic!("catalog changed before commit"),
    }
    assert!(futures::poll!(&mut update).is_pending());
    assert_eq!(panel_events(&mut events).await, 0);
    commit.send(()).unwrap();
    assert!(revoke.await.unwrap().1);
    assert_eq!(panel_events(&mut events).await, 1);
    assert!(update.await.unwrap().0.changed);
    assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn press_refuses_a_session_closed_before_the_writer_check() {
    let rig = &press_rig().await;
    let ctx = person();
    let action = button(rig).await;
    let (waiting, resume) = BEFORE_WRITE.arm(rig.id);
    let mut press = Box::pin(rig.run(&ctx, action.clone()));
    tokio::select! {
        reached = waiting => reached.unwrap(),
        _ = &mut press => panic!("press ended before close"),
    }
    let sessions = &rig.kernel.sessions;
    sessions
        .update(rig.id, None, Some(true), None)
        .await
        .unwrap();
    resume.send(()).unwrap();
    let outcome = press.await;
    assert_eq!(saved(rig).await, None);
    assert_eq!(outcome, StateNotSaved);
    sessions
        .update(rig.id, None, Some(false), None)
        .await
        .unwrap();
    assert_eq!(rig.run(&ctx, action).await, Pressed);
    assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn press_trap_snapshot_failure_full_disk_and_unknown_handle_keep_the_list() {
    for (key, expected) in [
        (8, StateNotSaved),
        (9, StateTooLarge),
        (7, StateNotSaved),
        (0, Pressed),
    ] {
        let lab = ready().await;
        let rig = &lab.rig;
        let mut events = watch_panel(rig);
        assert_eq!(rig.run(&person(), button(rig).await).await, Pressed);
        assert_eq!(panel_events(&mut events).await, 1);
        let mut action = button(rig).await;
        if let ExtensionAction::Press { handle, .. } = &mut action {
            *handle = key;
        }
        if key == 7 {
            DISK_FULL.arm(rig.id);
        }
        assert_eq!(rig.run(&person(), action).await, expected, "handle={key}");
        assert_eq!(panel_events(&mut events).await, 0);
        assert_eq!(saved(rig).await, Some((1, vec![b'1'])));
        lab.finish().await;
    }
}

#[tokio::test]
async fn panel_requires_current_consent_and_a_pinned_root() {
    let lab = ready().await;
    let rig = &lab.rig;
    let saved = rig.record().await;
    for case in ["tools", "pending", "stale", "off", "missing", "valid"] {
        let mut record = saved.clone();
        let approval = record
            .selection
            .extensions
            .iter_mut()
            .find(|item| item.id == "checklist")
            .unwrap();
        match case {
            "tools" => approval.mode = ExtensionMode::StampedToolsOnly,
            "pending" => approval.stamp.pending_from = Some(ProjectId::new()),
            "stale" => approval.stale = true,
            "off" => record.selection.enabled.clear(),
            "missing" => record.selection.extensions.clear(),
            _ => approval.mode = ExtensionMode::StampedPanelOnly,
        }
        rig.kernel
            .deps
            .store
            .write(WriteCmd::PutPluginSelection {
                scope: SelectionScope::Session(rig.id),
                record,
            })
            .await
            .unwrap();
        let result = rig.run(&person(), panel()).await;
        if case == "valid" {
            assert!(matches!(result, ExtensionOutcome::Panel { .. }));
        } else {
            assert_eq!(result, REFUSED, "{case}");
        }
    }
    fs::write(rig.dir.path().join("checklist/extra.txt"), "changed").unwrap();
    let plugins = &rig.kernel.deps.plugins;
    plugins.update("checklist").await.unwrap();
    rig.enable(&plugins.get("checklist").await.unwrap()).await;
    assert_eq!(rig.run(&person(), panel()).await, REFUSED);
    lab.finish().await;
}

#[test]
fn panel_waits_separately_from_tools() {
    let queue = Arc::new(Queue::default());
    let id = SessionId::new();
    let _first = queue.reserve("checklist", id).unwrap();
    let _second = queue.reserve("checklist", id).unwrap();
    let _panel = queue.reserve_for("checklist", id, true).unwrap();
    assert!(queue.reserve_for("checklist", id, true).is_err());
    assert!(queue.reserve("checklist", id).is_err());
}

async fn ready() -> Lab {
    let lab = Lab::new(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let rig = &lab.rig;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    lab.worker();
    lab
}

#[tokio::test]
async fn panel_change_reaches_only_the_direct_app_on_replay_and_live() {
    let lab = ready().await;
    check_changes(&lab, std::process::id(), false).await;
    lab.finish().await;
}

pub(super) async fn check_changes(lab: &Lab, pid: u32, inherited: bool) {
    use fleet_protocol::{EventBody, SubscriptionFilter};
    let rig = &lab.rig;
    let bus = rig.kernel.bus();
    let local = Some(pid);
    let agent = lab.child.id();
    let gui = ClientKind::Gui;
    let flag = &["extensions.panel_changed"][..];
    let other = SessionId::new();
    let mut clients = Vec::new();
    let after = Some(bus.head());
    assert_eq!(rig.run(&person(), button(rig).await).await, Pressed);
    let cases = [
        (gui, local, false, false, flag, rig.id),
        (gui, local, true, false, flag, rig.id),
        (gui, local, false, true, flag, rig.id),
        (gui, agent, true, false, flag, rig.id),
        (gui, agent, false, false, flag, rig.id),
        (ClientKind::Cli, local, false, false, flag, rig.id),
        (ClientKind::McpStdio, local, false, false, flag, rig.id),
        (gui, local, false, false, &[], rig.id),
        (gui, local, false, false, flag, other),
    ];
    let cases = if inherited { &cases[..2] } else { &cases[..] };
    for &(kind, pid, proof, remote, features, session) in cases {
        let mut wire = lab
            .connect_with(Codec::Json, kind, pid, proof, remote, features)
            .await;
        let filter = SubscriptionFilter {
            sessions: vec![session],
            ..Default::default()
        };
        let body = RequestBody::Subscribe { filter, after };
        wire.send(ClientMessage::Request(Request::new(1, body)))
            .await;
        assert!(matches!(
            wire.response(1).await.unwrap(),
            ResponseBody::Subscribed { .. }
        ));
        clients.push(wire);
    }
    assert_eq!(rig.run(&person(), button(rig).await).await, Pressed);
    bus.publish(EventBody::SessionPanelChanged {
        session: other,
        project: None,
    });
    let marker = ProjectId::new();
    bus.publish(EventBody::ProjectRemoved { id: marker });
    let mut received = Vec::new();
    for mut wire in clients {
        let mut seen = Vec::new();
        loop {
            let ServerMessage::Event(event) = wire.recv().await else {
                panic!("expected event")
            };
            match event.body {
                EventBody::SessionPanelChanged { session, .. } => seen.push(session),
                EventBody::ProjectRemoved { id } if id == marker => break,
                _ => {}
            }
        }
        assert_eq!(wire.panel_changes, !seen.is_empty());
        received.push(seen);
    }
    let session = rig.id;
    assert_eq!(received[0], [session, session]);
    if inherited {
        assert_eq!(received[1], Vec::<SessionId>::new());
        return;
    }
    assert_eq!(received[1..8], vec![Vec::<SessionId>::new(); 7]);
    assert_eq!(received[8], [other]);
}

#[tokio::test]
async fn panel_requires_a_direct_local_person() {
    check_panel_access(false).await;
    check_panel_access(true).await;
}

async fn check_panel_access(press: bool) {
    let lab = ready().await;
    let session = Some(lab.rig.id);
    let cli = ClientKind::Cli;
    let codec = Codec::Json;
    let mut person = lab.person(codec, cli).await;
    let agent = "`run_extension` uses a session panel, so only the person can do it, and this request comes from an agent session. Ask the person to do it themselves (in their own terminal or in the fleet app); do not try to work around this.";
    let remote = "Remote Control may not call `run_extension`.";
    let controller = lab.connect(codec, cli, None, false, true).await;
    let local = Some(std::process::id());
    let claimed = lab.connect(codec, cli, local, true, false).await;
    for (mut wire, refusal) in [
        (lab.agent(codec).await, Some(agent)),
        (lab.person(codec, ClientKind::McpStdio).await, None),
        (controller, Some(remote)),
        (claimed, None),
    ] {
        let action = if press {
            button(&lab.rig).await
        } else {
            panel()
        };
        let body = RequestBody::RunExtension(RunExtension {
            session,
            action: action.clone(),
        });
        wire.send(ClientMessage::Request(Request::new(7, body)))
            .await;
        let response = wire.response(7).await;
        if let Some(message) = refusal {
            let error = response.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unauthorized);
            assert_eq!(error.message, message);
        } else {
            assert_eq!(response.unwrap(), ResponseBody::ExtensionOutcome(REFUSED));
        }
        let reply = person.request(session, action).await;
        if press {
            assert_eq!(reply, Pressed);
        } else {
            assert!(matches!(reply, ExtensionOutcome::Panel { .. }));
        }
    }
    lab.finish().await;
}

#[tokio::test]
async fn panel_disable_and_close_before_the_first_byte() {
    check_first_byte(false).await;
    check_first_byte(true).await;
}

async fn check_first_byte(close: bool) {
    let lab = ready().await;
    let mut wire = lab.person(Codec::MessagePack, ClientKind::Gui).await;
    let request = RunExtension {
        session: Some(lab.rig.id),
        action: panel(),
    };
    assert!(matches!(
        wire.request(request.session, panel()).await,
        ExtensionOutcome::Panel { .. }
    ));
    let outcome = pending(&lab, &mut wire, &FIRST_BYTE, request, async |rig| {
        if close {
            rig.kernel
                .sessions
                .update(rig.id, None, Some(true), None)
                .await
                .unwrap();
        } else {
            rig.change(json!({"disable":["checklist"]})).await;
        }
    })
    .await;
    assert_eq!(outcome, REFUSED);
    lab.finish().await;
}

#[test]
fn panel_tree_and_plain_text_limits() {
    use fleet_protocol::response::{PanelElement::*, PanelNode};
    let node = |id, parent, element| PanelNode {
        id,
        parent,
        key: None,
        element,
    };
    let valid =
        |nodes: &mut [PanelNode]| super::super::super::panel::validate(&mut [], nodes).is_some();
    let mut nodes: Vec<_> = (0..1000).map(|id| node(id, None, List)).collect();
    assert!(valid(&mut nodes));
    nodes.push(node(1000, None, List));
    assert!(!valid(&mut nodes));
    let mut chain: Vec<_> = (0u32..25)
        .map(|id| node(id, id.checked_sub(1), List))
        .collect();
    assert!(valid(&mut chain[..24]));
    assert!(!valid(&mut chain));
    assert!(!valid(&mut [node(1, Some(2), List), node(2, None, List)]));
    assert!(!valid(&mut [node(1, None, List), node(1, None, List)]));
    let button = Button {
        label: "Done".into(),
        handle: 0,
    };
    assert!(!valid(&mut [
        node(1, None, button.clone()),
        node(2, None, button)
    ]));
    let mut text: Vec<_> = (0..64)
        .map(|id| node(id, None, Text("é".repeat(2048))))
        .collect();
    assert!(valid(&mut text));
    text.push(node(64, None, Text("x".into())));
    assert!(!valid(&mut text));
    text[0].key = Some("x".into());
    assert!(!valid(&mut text[..1]));
    assert!(!valid(&mut [node(0, None, Text("x".repeat(4097)))]));
    let dirty = "<a>\n\t\0\u{85}\u{61c}\u{200e}\u{200f}\u{202e}\u{2066}\u{2069}**";
    let mut tabs = [fleet_core::plugins::PanelTab {
        id: "main".into(),
        title: dirty.into(),
    }];
    super::super::super::panel::validate(&mut tabs, &mut []).unwrap();
    assert_eq!(tabs[0].title, "<a>**");
    let mut nodes = [
        node(0, None, Text(dirty.into())),
        node(
            1,
            None,
            Button {
                label: dirty.into(),
                handle: 7,
            },
        ),
    ];
    nodes[1].key = Some(dirty.into());
    assert!(valid(&mut nodes));
    let clean = json!(nodes);
    assert_eq!(clean[0]["element"]["Text"], "<a>**");
    assert_eq!(clean[1]["element"]["Button"]["label"], "<a>**");
    assert_eq!(clean[1]["key"], "<a>**");
}
