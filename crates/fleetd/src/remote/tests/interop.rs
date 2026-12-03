//! Opt-in Canopy controller against fleetd's real `HostEnv` and daemon.

use std::path::{Path, PathBuf};

use serde_json::Value as Json;
use tokio::io::{AsyncBufReadExt as _, BufReader};

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FLEET_CANOPY_INTEROP: never run in CI"]
async fn canopy_controls_real_host() {
    let checkout = PathBuf::from(
        std::env::var_os("FLEET_CANOPY_INTEROP")
            .expect("set FLEET_CANOPY_INTEROP to an absolute Canopy checkout"),
    );
    assert!(checkout.is_absolute());
    assert!(
        checkout
            .join("packages/remote-session/src/index.ts")
            .is_file()
    );
    assert!(std::env::var_os("CI").is_none(), "interop never runs in CI");

    let mut rig = Rig::new().await;
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&rig.kernel),
        fleet_daemon::server::ServerOptions::default(),
    )
    .await
    .unwrap();
    let serving = tokio::spawn(server.run());
    let device = rig.enable().await;
    let result = AssertUnwindSafe(tokio::time::timeout(
        Duration::from_secs(90),
        // Boxed: the run future is large (clippy::large_futures).
        Box::pin(run(&rig, &device, &checkout)),
    ))
    .catch_unwind()
    .await;
    rig.finish().await;
    serving.abort();
    let _ = serving.await;
    match result {
        Ok(result) => result.expect("Canopy interop exceeded 90 seconds"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn run(rig: &Rig, device: &DeviceInfo, checkout: &Path) {
    let browser_pkcs8 = Identity::generate_pkcs8().unwrap();
    let browser = Identity::from_pkcs8(&browser_pkcs8).unwrap();
    let root_pkcs8 = Identity::generate_pkcs8().unwrap();
    let root = Identity::from_pkcs8(&root_pkcs8).unwrap();
    let session_pkcs8 = Identity::generate_pkcs8().unwrap();
    let session = Identity::from_pkcs8(&session_pkcs8).unwrap();
    let controller = |identity: &Identity, pkcs8: &[u8], kind| {
        let token = rig.stub.token(&identity.device_id(), Some(kind));
        json!({"pkcs8": fleet_relay::b64::encode(pkcs8), "token": token.token.as_str()})
    };
    let ResponseBody::RemotePairingLink(link) = rig.call(RequestBody::OpenRemotePairing).await
    else {
        panic!("pairing link");
    };
    let install_id = rig
        .kernel
        .remote_control()
        .run()
        .borrow()
        .as_ref()
        .unwrap()
        .install_id
        .clone();
    let config = json!({
        "relayUrl": rig.stub.url(),
        "host": {"deviceId": device.device_id.as_str(), "publicKey": device.public_key.to_base64url()},
        "link": link.link,
        "installId": install_id,
        "browser": controller(&browser, &browser_pkcs8, DeviceKind::Browser),
        "wrongKind": controller(&browser, &browser_pkcs8, DeviceKind::Hosted),
        "root": controller(&root, &root_pkcs8, DeviceKind::Hosted),
        "session": controller(&session, &session_pkcs8, DeviceKind::Hosted),
    });
    let harness = Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-relay/interop/host.mts");
    let mut child = tokio::process::Command::new("node")
        .args(["--import", "tsx"])
        .arg(harness)
        .current_dir(checkout)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").expect("PATH"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // A loader failure or upstream exception can contain credentials.
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start Node with Canopy's tsx loader");
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    input
        .write_all(format!("{config}\n").as_bytes())
        .await
        .unwrap();
    let mut passed = Vec::new();
    let mut complete = false;
    while let Some(line) = lines.next_line().await.unwrap() {
        // Never print raw child output: the protocol also carries the SAS.
        assert!(line.len() < 16_384, "bounded interop message");
        let message: Json = serde_json::from_str(&line).expect("interop JSON message");
        match message["op"].as_str() {
            Some("approve") => {
                let pending = rig.pending().await;
                assert_eq!(pending.kind, RemoteKind::Hosted);
                assert!(
                    pending.code == message["code"].as_str().unwrap(),
                    "SAS matches"
                );
                assert!(
                    rig.state()
                        .await
                        .devices
                        .iter()
                        .all(|pin| pin.device != root.device_id().as_str())
                );
                rig.call(RequestBody::DecideRemotePairing {
                    request: pending.request,
                    approve: true,
                })
                .await;
                input.write_all(b"{\"ok\":true}\n").await.unwrap();
            }
            Some("check-unpaired") => {
                let state = rig.state().await;
                assert!(
                    state.pairing.pending.is_empty(),
                    "wrong proof must not create a pending SAS request"
                );
                assert!(
                    state
                        .devices
                        .iter()
                        .all(|pin| pin.device != browser.device_id().as_str())
                );
                input.write_all(b"{\"ok\":true}\n").await.unwrap();
            }
            Some("remove-before-hello3") => {
                assert!(
                    rig.state()
                        .await
                        .devices
                        .iter()
                        .any(|pin| pin.device == browser.device_id().as_str())
                );
                rig.call(RequestBody::RemoveRemoteDevice {
                    device: browser.device_id().to_string(),
                })
                .await;
                assert!(
                    rig.state()
                        .await
                        .devices
                        .iter()
                        .all(|pin| pin.device != browser.device_id().as_str())
                );
                input.write_all(b"{\"ok\":true}\n").await.unwrap();
            }
            Some("pass") => {
                let name = message["scenario"].as_str().unwrap();
                assert!(SCENARIOS.contains(&name), "known scenario name");
                assert!(!passed.iter().any(|previous| previous == name));
                let refusal = match name {
                    "removed-between-hello2-and-hello3" => {
                        Some("This computer is not allowed to connect.")
                    }
                    "unpaired-hello1"
                    | "malformed-delegation-hello1"
                    | "wrong-kind-hello1"
                    | "removed-device-hello1" => Some("This computer has not allowed that device."),
                    _ => None,
                };
                if let Some(refusal) = refusal {
                    assert_eq!(message["refusal"].as_str(), Some(refusal));
                    assert_eq!(message["code"], "unauthorized_peer");
                    eprintln!("Canopy real-host interop PASS {name}: {refusal}");
                } else {
                    eprintln!("Canopy real-host interop PASS {name}");
                }
                passed.push(name.to_owned());
            }
            Some("failure") => {
                // Only report an enumerated scenario, never upstream error text.
                let name = message["scenario"].as_str().unwrap_or("setup");
                assert!(name == "setup" || SCENARIOS.contains(&name));
                panic!("Canopy real-host interop FAIL {name} (upstream error redacted)");
            }
            Some("complete") => complete = true,
            _ => panic!("unexpected interop message"),
        }
    }
    assert!(
        child.wait().await.unwrap().success(),
        "Node exited unsuccessfully"
    );
    assert!(
        complete,
        "Node did not report completion (check Node/tsx dependencies)"
    );
    assert_eq!(passed, SCENARIOS);
}

const SCENARIOS: &[&str] = &[
    "unpaired-hello1",
    "wrong-proof",
    "browser-link-pairing",
    "browser-hello-1022-and-decoded-snapshot",
    "hosted-code-pairing-person-approval",
    "hosted-root-install-id-parser-and-snapshot-refusal",
    "delegated-hosted-hello-1022-and-decoded-snapshots",
    "malformed-delegation-hello1",
    "wrong-kind-hello1",
    "removed-between-hello2-and-hello3",
    "removed-device-hello1",
];
