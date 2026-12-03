//! Opt-in Canopy interop over the real loopback relay: identity and pairing
//! proof (wire spec §§3–5), RPC requests (wire spec §7), and controller hello
//! negotiation (wire spec §§8.1–8.2).

#![expect(
    clippy::unwrap_used,
    reason = "interop integration setup should fail immediately when a fixture or assertion is invalid"
)]

use std::{
    future::Future,
    path::Path,
    process::{ExitStatus, Stdio},
    sync::Arc,
    time::Duration,
};

use fleet_relay::{
    DeviceInfo, DeviceKind, Identity, Platform, b64,
    codec::Value,
    handshake::{self, AuthRequest, Grant, Purpose},
    manager::{self, ManagerHandle, ManagerOptions},
    pairing::{self, PairingSecret},
    relay::{self, RelayHandle, RelayOptions},
    rpc::{self, Handler, RemoteError, RpcHandle, RpcOptions},
    session::{self, HostFeatures, HostInfo},
    testing::stub_relay::StubRelay,
};
use rustls::RootCertStore;
use serde_json::{Value as JsonValue, json};
use tokio::{io::AsyncReadExt, process::Command, task::JoinHandle, time::timeout};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const CHILD_TIMEOUT: Duration = Duration::from_secs(30);
const CHILD_REAP_TIMEOUT: Duration = Duration::from_secs(5);
const HOST_NAME: &str = "Fleet interop host";
const ECHO_MESSAGE: &str = "fleet relay interop";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FLEET_CANOPY_INTEROP to point at a read-only Canopy checkout"]
async fn canopy_portable_remote_session_pairs_and_controls_fleet_host() {
    let Some(canopy_checkout) = std::env::var_os("FLEET_CANOPY_INTEROP") else {
        return;
    };
    let canopy_checkout = std::path::PathBuf::from(canopy_checkout);
    assert!(
        canopy_checkout
            .join("packages/remote-session/src/index.ts")
            .is_file(),
        "Canopy checkout is missing the portable remote-session entry point"
    );
    let stub = StubRelay::start().await.unwrap();
    let host_identity =
        Arc::new(Identity::from_pkcs8(&Identity::generate_pkcs8().unwrap()).unwrap());
    let host_device = make_device(&host_identity);
    let pairing_secret_bytes = [0xa5; 32];
    let pairing_secret = Arc::new(PairingSecret::from_bytes(&pairing_secret_bytes).unwrap());
    let host = TestHost::start(
        &stub,
        Arc::clone(&host_identity),
        host_device,
        Arc::clone(&pairing_secret),
    )
    .await;

    let controller_pkcs8 = Identity::generate_pkcs8().unwrap();
    let controller_identity = Identity::from_pkcs8(&controller_pkcs8).unwrap();
    let controller_token = stub.token(&controller_identity.device_id(), Some(DeviceKind::Browser));
    let host_device_id = host.device.device_id.to_string();
    let host_public_key = host.device.public_key.to_base64url();

    let harness_result = run_canopy_harness(
        &canopy_checkout,
        &stub.url(),
        &controller_token.token,
        &host_device_id,
        &host_public_key,
        &b64::encode(&controller_pkcs8),
        &b64::encode(&pairing_secret_bytes),
    )
    .await;

    host.shutdown().await;
    stub.stop().await;

    let (status, stdout) =
        harness_result.expect("Canopy interop child should finish within its deadline");
    let output = String::from_utf8_lossy(&stdout);
    assert!(status.success(), "Canopy interop child failed: {output}");
    let mut result: JsonValue =
        serde_json::from_slice(&stdout).expect("Canopy interop child should emit one JSON result");
    eprintln!("{}", output.trim());
    // Canopy's browser sends its own build's version as minVersion; fleet's
    // 1018 must satisfy it under Canopy's restricted-kind rule.
    let canopy_version = result["controllerHello"]
        .as_object_mut()
        .and_then(|hello| hello.remove("canopyProtocolVersion"))
        .and_then(|version| version.as_u64())
        .expect("the harness reports Canopy's protocol version");
    assert!((18..1018).contains(&canopy_version), "{canopy_version}");

    assert_eq!(
        result,
        json!({
            "ok": true,
            "proofPairing": {
                "approved": true,
                "method": "proof",
                "matchesHostIdentity": true
            },
            "codePairing": {
                "approved": true,
                "method": "code",
                "matchesHostIdentity": true
            },
            "wrongProofApproved": false,
            "controllerHello": {
                "protocolVersion": 1018,
                "controllerProfiles": true,
                "pairingProof": true
            },
            "echo": {
                "channel": "interop.echo",
                "args": [{ "message": ECHO_MESSAGE }]
            }
        })
    );
}

async fn run_canopy_harness(
    checkout: &Path,
    relay_url: &str,
    relay_token: &str,
    host_device_id: &str,
    host_public_key: &str,
    controller_pkcs8: &str,
    pairing_secret: &str,
) -> Result<(ExitStatus, Vec<u8>), String> {
    let path = std::env::var_os("PATH").ok_or_else(|| "PATH is not set".to_owned())?;
    let harness = Path::new(env!("CARGO_MANIFEST_DIR")).join("interop/harness.mts");
    let mut child = Command::new("node")
        .arg("--import")
        .arg("tsx")
        .arg(harness)
        .current_dir(checkout)
        .env_clear()
        .env("PATH", path)
        .env("RELAY_URL", relay_url)
        .env("RELAY_TOKEN", relay_token)
        .env("HOST_DEVICE_ID", host_device_id)
        .env("HOST_PUBLIC_KEY", host_public_key)
        .env("CONTROLLER_PKCS8", controller_pkcs8)
        .env("PAIRING_SECRET", pairing_secret)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("could not start Node Canopy interop child: {error}"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| "Node Canopy interop stdout was not piped".to_owned())?;
    let stdout_reader = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).await.map(|_| bytes)
    });

    let status = match timeout(CHILD_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            let _ = child.start_kill();
            let _ = timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
            stdout_reader.abort();
            return Err(format!(
                "could not wait for Node Canopy interop child: {error}"
            ));
        }
        Err(_) => {
            let _ = child.start_kill();
            let _ = timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
            stdout_reader.abort();
            return Err("Node Canopy interop child exceeded its 30-second deadline".to_owned());
        }
    };
    let stdout = stdout_reader
        .await
        .map_err(|_| "Node Canopy interop stdout reader failed".to_owned())?
        .map_err(|error| format!("could not read Node Canopy interop stdout: {error}"))?;

    Ok((status, stdout))
}

struct TestHost {
    device: DeviceInfo,
    manager: ManagerHandle,
    relay: RelayHandle,
    accept_task: JoinHandle<()>,
}

impl TestHost {
    async fn start(
        stub: &StubRelay,
        identity: Arc<Identity>,
        device: DeviceInfo,
        pairing_secret: Arc<PairingSecret>,
    ) -> Self {
        let token_source = stub.token_source(&device.device_id, None);
        let (relay, events) = relay::connect(
            RelayOptions {
                tls: client_tls_config(),
                allow_loopback: true,
                device: device.clone(),
            },
            token_source,
        );
        let (manager, mut incoming) = manager::spawn(
            Arc::clone(&identity),
            relay.clone(),
            events,
            InteropAuthorizer,
            ManagerOptions::default(),
        );
        timeout(IO_TIMEOUT, wait_manager_ready(&manager))
            .await
            .unwrap();

        let host_info = Arc::new(host_info());
        let accept_task = tokio::spawn(async move {
            let mut rpc_handles: Vec<RpcHandle> = Vec::new();
            while let Some(incoming) = incoming.recv().await {
                let handler = HostRpcHandler {
                    purpose: incoming.purpose,
                    transcript: incoming.transcript,
                    grant: incoming.grant,
                    host: Arc::clone(&host_info),
                    pairing_secret: Arc::clone(&pairing_secret),
                };
                let rpc = rpc::spawn(
                    incoming.secure_session,
                    incoming.inbound,
                    handler,
                    RpcOptions::default(),
                );
                rpc_handles.push(rpc);
            }
        });

        Self {
            device,
            manager,
            relay,
            accept_task,
        }
    }

    async fn shutdown(self) {
        self.manager.shutdown();
        self.relay.shutdown();
        let mut accept_task = self.accept_task;
        if timeout(IO_TIMEOUT, &mut accept_task).await.is_err() {
            accept_task.abort();
            let _ = accept_task.await;
        }
    }
}

struct InteropAuthorizer;

impl handshake::Authorizer for InteropAuthorizer {
    fn authorize(&self, request: AuthRequest<'_>) -> impl Future<Output = Option<Grant>> + Send {
        let grant = Grant {
            kind: request
                .presence
                .device
                .map_or(DeviceKind::Desktop, DeviceInfo::kind),
            kind_authenticated: request.presence.relay_binds_kind
                && request.presence.device.is_some(),
            delegated: None,
        };
        std::future::ready(Some(grant))
    }
}

struct HostRpcHandler {
    purpose: Purpose,
    transcript: [u8; 32],
    grant: Option<Grant>,
    host: Arc<HostInfo>,
    pairing_secret: Arc<PairingSecret>,
}

impl Handler for HostRpcHandler {
    fn request(
        &self,
        method: String,
        params: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
        let result = match method.as_str() {
            session::HELLO_METHOD => match self.purpose {
                Purpose::Pair => session::pairing_hello(&params, &self.host),
                Purpose::Control => self
                    .grant
                    .as_ref()
                    .map(|grant| session::negotiate(&params, grant.kind, &self.host))
                    .ok_or_else(|| {
                        RemoteError::new(
                            fleet_relay::rpc::codes::CONTROLLER_REFUSED,
                            "The controller profile does not match this device.",
                        )
                    })
                    .and_then(|result| result.map(|(hello, _)| hello)),
            },
            "pair.request" => {
                let proof = params.get("proof").and_then(Value::as_str);
                let requested_kind = params.get("kind").and_then(Value::as_str);
                let approved = match (self.purpose, proof, self.grant.as_ref()) {
                    (Purpose::Pair, Some(proof), Some(grant)) => {
                        grant.kind_authenticated
                            && requested_kind == Some(grant.kind.as_str())
                            && pairing::verify_proof(&self.pairing_secret, &self.transcript, proof)
                    }
                    (Purpose::Pair, None, Some(grant)) => {
                        grant.kind_authenticated && requested_kind == Some(grant.kind.as_str())
                    }
                    _ => false,
                };
                Ok(Value::object([
                    ("approved", Value::Bool(approved)),
                    ("name", Value::String(self.host.name.clone())),
                    (
                        "platform",
                        Value::String(self.host.platform.as_str().to_owned()),
                    ),
                ]))
            }
            "ipc.invoke" => Ok(params),
            _ => Err(RemoteError::unknown_method(&method)),
        };
        std::future::ready(result)
    }

    fn event(&self, _name: String, _payload: Value) {}
}

fn make_device(identity: &Identity) -> DeviceInfo {
    let public_key = *identity.public_key();
    DeviceInfo {
        device_id: public_key.device_id(),
        name: HOST_NAME.to_owned(),
        platform: Platform::Linux,
        kind: None,
        app_version: "1.0.0-interop".to_owned(),
        public_key,
        accepts_remote_control: true,
    }
}

fn host_info() -> HostInfo {
    HostInfo {
        name: HOST_NAME.to_owned(),
        platform: Platform::Linux,
        app_version: "4.2.0-interop".to_owned(),
        // Fleet's answer (plan O7): 1000 + the Canopy version last verified.
        protocol_version: 1018,
        features: HostFeatures {
            controller_profiles: true,
            pairing_proof: true,
            hosted_delegation: false,
            pair_revoke: true,
        },
    }
}

fn client_tls_config() -> Arc<rustls::ClientConfig> {
    Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth(),
    )
}

async fn wait_manager_ready(manager: &ManagerHandle) {
    while !manager.presence().ready {
        tokio::task::yield_now().await;
    }
}
