use super::*;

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
async fn panel_requires_a_direct_local_person() {
    let lab = ready().await;
    let session = Some(lab.rig.id);
    let cli = ClientKind::Cli;
    let codec = Codec::Json;
    let mut person = lab.person(codec, cli).await;
    let agent = "`run_extension` reads a session panel, so only the person can do it, and this request comes from an agent session. Ask the person to do it themselves (in their own terminal or in the fleet app); do not try to work around this.";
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
        assert!(matches!(
            person.request(session, panel()).await,
            ExtensionOutcome::Panel { .. }
        ));
        let body = RequestBody::RunExtension(RunExtension {
            session,
            action: panel(),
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
    }
    lab.finish().await;
}

#[tokio::test]
async fn panel_disable_and_close_before_the_first_byte() {
    let mut replies = Vec::new();
    for close in [false, true] {
        let lab = ready().await;
        let mut wire = lab.person(Codec::MessagePack, ClientKind::Gui).await;
        let session = Some(lab.rig.id);
        assert!(matches!(
            wire.request(session, panel()).await,
            ExtensionOutcome::Panel { .. }
        ));
        let request = RunExtension {
            session,
            action: panel(),
        };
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
        replies.push(outcome);
        lab.finish().await;
    }
    assert_eq!(replies, [REFUSED, REFUSED]);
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
    let mut nodes: Vec<_> = (0..2000).map(|id| node(id, None, List)).collect();
    assert!(valid(&mut nodes));
    nodes.push(node(2000, None, List));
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
