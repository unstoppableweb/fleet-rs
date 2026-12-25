#[tokio::test]
#[allow(
    clippy::print_stdout,
    reason = "the baseline capture reads these records"
)]
async fn approval_projection_preserves_main_raw_trace_native_wait() {
    use fleet_core::ItemId;
    use fleet_core::event::{EventKind, Item, NATIVE_WAIT_TOOL, ToolCall, ToolKind, ToolStatus};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    for projected in [false, true] {
        if projected && TRACE_APPROVAL_BASELINE {
            break;
        }
        let (rig, root) = steer_rig().await;
        let turn = rig.send_into_wait(root, "!wait-drop").await;
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let sink = rig.probe.sink(root);
        let ids = [ItemId::new(), ItemId::new()];
        let mut observed = Vec::new();
        for (step, (index, raw, shown, raw_event)) in [
            (
                0,
                ToolStatus::AwaitingApproval,
                ToolStatus::AwaitingApproval,
                true,
            ),
            (1, ToolStatus::Denied, ToolStatus::Denied, true),
            (0, ToolStatus::Denied, ToolStatus::AwaitingApproval, true),
            (0, ToolStatus::Denied, ToolStatus::Running, false),
            (1, ToolStatus::Running, ToolStatus::Running, true),
            (0, ToolStatus::Completed, ToolStatus::Completed, true),
            (1, ToolStatus::Completed, ToolStatus::Completed, true),
        ]
        .into_iter()
        .enumerate()
        {
            let mut item_index = None;
            if projected || raw_event {
                let id = ids[index];
                let title = format!("Synthetic wait update {step}");
                let status = if projected { shown } else { raw };
                let item = Item {
                    created_at: None,
                    source: None,
                    id,
                    turn: Some(turn),
                    body: ItemBody::ToolCall(ToolCall {
                        name: NATIVE_WAIT_TOOL.into(),
                        title: title.clone(),
                        kind: ToolKind::Other,
                        input: Value::Null,
                        status: raw,
                        output: None,
                        output_blob: None,
                    }),
                    native_id: Some(format!("synthetic-wait-{index}").into()),
                    parent: None,
                    order: None,
                    hosted_message_id: None,
                };
                let event = trace_approval_wait_event(item, projected.then_some(shown), raw_event);
                match event {
                    HarnessEvent::Event(_) => tokio::time::timeout(WAIT, sink.send(event))
                        .await
                        .unwrap()
                        .unwrap(),
                    other => send_approval_projection(&sink, other).await,
                }
                let published = tokio::time::timeout(WAIT, async {
                    loop {
                        if let Some(crate::bus::Delivery::Event(envelope)) = sub.next().await
                            && let EventBody::Session { event, .. } = &*envelope.body
                            && event.session == root
                            && let EventKind::ItemUpserted { item } = &event.kind
                            && let ItemBody::ToolCall(call) = &item.body
                            && call.title == title
                        {
                            assert_eq!(call.status, status);
                            break item.id;
                        }
                    }
                })
                .await
                .unwrap();
                assert_eq!(published, id);
                if raw_event {
                    item_index = ids.iter().position(|id| *id == published);
                }
            }
            observed.push(json!([
                item_index,
                rig.kernel.sessions.in_native_wait(root)
            ]));
        }
        if TRACE_APPROVAL_BASELINE {
            println!("MAIN_TRACE daemon_native_wait {}", json!(observed));
        } else {
            let fixture: Value = serde_json::from_str(include_str!(
                "../../../fleet-harness-acp/tests/fixtures/approval-main-trace.json"
            ))
            .unwrap();
            assert_eq!(json!(observed), fixture["daemon_native_wait"]);
        }
        rig.kernel.shutdown().await;
    }
}
