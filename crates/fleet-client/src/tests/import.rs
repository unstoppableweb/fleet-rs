//! The import requests and the stepwise apply, against a fake daemon.

use std::path::PathBuf;

use fleet_core::import::{
    ImportCounts, ImportInstall, ImportItem, ImportItemKind, ImportItemResult, ImportOptions,
    ImportOutcome, ImportReport, ImportSourceKind, ImportState,
};
use fleet_protocol::{ErrorCode, ProtoError, RequestBody, ResponseBody};
use tokio::io::DuplexStream;

use super::{Fake, Script, TOKEN};
use crate::{Client, ClientError, ConnectOptions};

async fn pair() -> (Client, Fake<DuplexStream>) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let script = Script::default();
    let server = tokio::spawn(async move { Fake::accept(b, &script).await });
    let client = Client::handshake_over(a, TOKEN, &ConnectOptions::default())
        .await
        .expect("handshake");
    (client, server.await.unwrap().expect("accepted"))
}

fn item(id: &str, kind: ImportItemKind) -> ImportItem {
    ImportItem {
        id: id.into(),
        kind,
        name: id.to_owned(),
        group: None,
        state: ImportState::New,
        reason: None,
        fleet_ref: None,
        selected: true,
        facts: vec![],
        notes: vec![],
        worktrees: 0,
    }
}

fn report(items: &[&ImportItem], outcome: ImportOutcome) -> ResponseBody {
    ResponseBody::ImportReport(ImportReport {
        source: ImportSourceKind::Canopy,
        dry_run: false,
        results: items
            .iter()
            .map(|item| ImportItemResult::new(item, outcome))
            .collect(),
    })
}

#[tokio::test]
async fn detect_and_scan_send_absolute_roots_and_return_the_payloads() {
    let (client, mut fake) = pair().await;
    let install = ImportInstall {
        source: ImportSourceKind::Canopy,
        root: "/home/me/.canopy".into(),
        label: "Canopy".into(),
        counts: ImportCounts::default(),
        notes: vec![],
    };
    let detect = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .detect_imports(
                    Some(ImportSourceKind::Canopy),
                    vec![PathBuf::from("relative")],
                )
                .await
        }
    });
    let request = fake.request().await;
    let RequestBody::DetectImports {
        source,
        extra_roots,
    } = &request.body
    else {
        panic!("{:?}", request.body)
    };
    assert_eq!(*source, Some(ImportSourceKind::Canopy));
    assert!(extra_roots[0].is_absolute(), "{extra_roots:?}");
    fake.respond(
        request.id,
        ResponseBody::ImportInstalls(vec![install.clone()]),
    )
    .await;
    assert_eq!(detect.await.unwrap().unwrap(), vec![install]);

    // A response of the wrong kind is an error, not a panic.
    let scan = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .scan_import(ImportSourceKind::Canopy, "/home/me/.canopy".into())
                .await
        }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    assert!(matches!(
        scan.await.unwrap(),
        Err(ClientError::UnexpectedResponse { .. })
    ));
}

#[tokio::test]
async fn stepwise_apply_sends_each_item_alone_and_all_skills_together() {
    let (client, mut fake) = pair().await;
    let project = item("project:a", ImportItemKind::Project);
    let skill_a = item("skill:s/a", ImportItemKind::Skill);
    let plugin = item("plugin:m/p", ImportItemKind::Plugin);
    let skill_b = item("skill:s/b", ImportItemKind::Skill);
    let items = vec![
        project.clone(),
        skill_a.clone(),
        plugin.clone(),
        skill_b.clone(),
    ];

    let walk = tokio::spawn({
        let client = client.clone();
        async move {
            let mut steps = Vec::new();
            let root = PathBuf::from("/home/me/.canopy");
            let report = client
                .apply_import_stepwise(
                    ImportSourceKind::Canopy,
                    &root,
                    &items,
                    ImportOptions::default(),
                    |step| steps.push(step.iter().map(|r| r.id.to_string()).collect::<Vec<_>>()),
                )
                .await;
            (steps, report)
        }
    });

    let first = fake.request().await;
    let RequestBody::ApplyImport { items, .. } = &first.body else {
        panic!()
    };
    assert_eq!(items, std::slice::from_ref(&project.id));
    fake.respond(first.id, report(&[&project], ImportOutcome::Imported))
        .await;

    // A failing step does not stop the walk.
    let second = fake.request().await;
    let RequestBody::ApplyImport { items, .. } = &second.body else {
        panic!()
    };
    assert_eq!(items, std::slice::from_ref(&plugin.id));
    fake.fail(
        second.id,
        ProtoError::new(ErrorCode::Unavailable, "daemon is busy"),
    )
    .await;

    let third = fake.request().await;
    let RequestBody::ApplyImport { items, .. } = &third.body else {
        panic!()
    };
    assert_eq!(items, &[skill_a.id.clone(), skill_b.id.clone()]);
    fake.respond(
        third.id,
        report(&[&skill_a, &skill_b], ImportOutcome::Imported),
    )
    .await;

    let (steps, report) = walk.await.unwrap();
    assert_eq!(
        steps,
        [
            vec!["project:a".to_owned()],
            vec!["plugin:m/p".to_owned()],
            vec!["skill:s/a".to_owned(), "skill:s/b".to_owned()]
        ]
    );
    let outcomes: Vec<_> = report.results.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [
            ImportOutcome::Imported,
            ImportOutcome::Failed,
            ImportOutcome::Imported,
            ImportOutcome::Imported
        ]
    );
    assert!(
        report.results[1]
            .message
            .as_deref()
            .unwrap()
            .contains("busy")
    );
}

#[tokio::test]
async fn a_daemon_without_import_fails_locally() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let script = Script::default().without_method("scan_import");
    let server = tokio::spawn(async move { Fake::accept(b, &script).await });
    let client = Client::handshake_over(a, TOKEN, &ConnectOptions::default())
        .await
        .expect("handshake");
    let _fake = server.await.unwrap().expect("accepted");
    let error = client
        .scan_import(ImportSourceKind::Canopy, "/x".into())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "scan_import"
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn skills_beyond_one_request_are_split() {
    use fleet_core::import::MAX_IMPORT_ITEMS;
    let (client, mut fake) = pair().await;
    let items: Vec<ImportItem> = (0..=MAX_IMPORT_ITEMS)
        .map(|n| item(&format!("skill:s/{n}"), ImportItemKind::Skill))
        .collect();
    let walk = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .apply_import_stepwise(
                    ImportSourceKind::Canopy,
                    std::path::Path::new("/c"),
                    &items,
                    ImportOptions::default(),
                    |_| {},
                )
                .await
        }
    });
    for expected in [MAX_IMPORT_ITEMS, 1] {
        let request = fake.request().await;
        let RequestBody::ApplyImport { items, .. } = &request.body else {
            panic!()
        };
        assert_eq!(items.len(), expected);
        let sent: Vec<ImportItem> = items
            .iter()
            .map(|id| item(id.as_str(), ImportItemKind::Skill))
            .collect();
        fake.respond(
            request.id,
            report(&sent.iter().collect::<Vec<_>>(), ImportOutcome::Imported),
        )
        .await;
    }
    assert_eq!(walk.await.unwrap().results.len(), MAX_IMPORT_ITEMS + 1);
}
