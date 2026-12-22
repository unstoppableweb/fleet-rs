//! The daemon-owned Remote Control host. Disabled costs one parked watch task.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
};

use fleet_core::remote::{
    AdmitRefusal, LeaseEnd, MessagingChannel, MintFailure, PairingOutcome, PairingRequest,
    PinRecord, RemoteErrorReason, RemoteKind, RemoteState,
};
use fleet_daemon::canopy::remote::{RemoteRun, RemoteService, SessionLease};
use fleet_relay::Identity;
use fleet_remote::{Host, HostEnv, HostHandle, Lease, MintedToken, RelayTrust, RevokeFailed};
use parking_lot::Mutex;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};

type Leases = Arc<Mutex<HashMap<String, Weak<SessionLease>>>>;

struct DaemonHostEnv {
    service: Arc<RemoteService>,
    // The run this host serves. A host that outlives its run (a run change
    // while it drains) is refused admission and pairing.
    run: u64,
    identity: Arc<Identity>,
    install_id: String,
    trust: RelayTrust,
    leases: Leases,
    connector: fleet_client::Connector,
}

impl DaemonHostEnv {
    fn new(
        service: Arc<RemoteService>,
        run: &RemoteRun,
        connector: fleet_client::Connector,
    ) -> Result<Self, RemoteErrorReason> {
        // Borrow the watch's secret only while constructing the signing identity.
        let identity =
            Identity::from_pkcs8(&run.pkcs8).map_err(|_| RemoteErrorReason::StorageUnavailable)?;
        let tls =
            fleet_oauth::http::tls_config().map_err(|_| RemoteErrorReason::RelayUnreachable)?;
        Ok(Self {
            service,
            run: run.generation,
            identity: Arc::new(identity),
            install_id: run.install_id.clone(),
            trust: RelayTrust {
                tls: Arc::new(tls.clone()),
                allow_loopback: run.allow_loopback,
            },
            leases: Arc::default(),
            connector,
        })
    }
}

struct DaemonLease {
    inner: Arc<SessionLease>,
    leases: Leases,
}

impl Lease for DaemonLease {
    fn pin_current(&self) -> bool {
        self.inner.pin_current()
    }

    fn id(&self) -> &str {
        self.inner.id()
    }

    fn ended(&self) -> Pin<Box<dyn Future<Output = LeaseEnd> + Send + '_>> {
        Box::pin(self.inner.ended())
    }

    fn end(&self) -> Option<LeaseEnd> {
        self.inner.end()
    }
}

impl Drop for DaemonLease {
    fn drop(&mut self) {
        self.leases.lock().remove(self.id());
    }
}

impl HostEnv for DaemonHostEnv {
    async fn read_slack(
        &self,
        owner: &str,
        chat: &str,
        query: fleet_core::remote::SlackRead<'_>,
        open: impl Fn() -> bool + Send + Sync,
    ) -> Result<fleet_remote::env::SlackReply, &'static str> {
        let source = Some((self.run, owner.to_owned()));
        let access = self.service.slack_reads();
        self.service
            .read_slack(source, chat, query, open, fleet_remote::env::slack_page)
            .await
            .map(|value| (value, access))
    }

    async fn deliver_slack(
        &self,
        owner: &str,
        id: &str,
        command: &fleet_relay::codec::Value,
        active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> Result<fleet_relay::codec::Value, &'static str> {
        use fleet_core::remote::MessagingChannel::Slack;
        use fleet_relay::codec::Value;
        let field = |key| command.get(key).and_then(Value::as_str).unwrap_or_default();
        RemoteService::check_slack_text(field("text"))?;
        if !self.service.messaging_active_for_run(self.run, Slack) {
            return Err("This computer isn't listening for Slack mentions yet.");
        }
        if !matches!(command, Value::Object(fields) if fields.len() == 4) {
            return Err("Invalid Slack message.");
        }
        let (chat, message) = (field("chatId"), field("userMessageId"));
        let source = (self.run, owner.to_owned());
        self.service
            .deliver_slack_for_run(Some(source), id, chat, message, field("text"), active)
            .await
            .map(Into::into)
    }

    fn identity(&self) -> Arc<Identity> {
        Arc::clone(&self.identity)
    }
    fn name(&self) -> watch::Receiver<String> {
        self.service.name()
    }
    fn install_id(&self) -> String {
        self.install_id.clone()
    }
    fn relay_trust(&self) -> RelayTrust {
        self.trust.clone()
    }

    async fn mint_token(&self) -> Result<MintedToken, MintFailure> {
        let parts = self.service.mint_relay_token().await?;
        Ok(MintedToken {
            token: parts.token,
            relay_url: parts.relay_url,
            expires_at: parts.expires_at,
        })
    }

    fn messaging_active(&self, channel: MessagingChannel) -> bool {
        self.service.messaging_active_for_run(self.run, channel)
    }

    fn pinned(&self, device_id: &str) -> Option<PinRecord> {
        self.service.pinned(device_id)
    }

    fn pinned_by_key(&self, public_key: &str) -> Option<PinRecord> {
        self.service.pinned_by_key(public_key)
    }

    async fn pair_by_proof(
        &self,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
    ) -> PairingOutcome {
        self.service
            .pair_by_proof_for_run(self.run, request, transcript, proof)
            .await
    }

    fn daemon(&self) -> fleet_client::Connector {
        self.connector.clone()
    }

    async fn request_pairing(&self, request: PairingRequest) -> PairingOutcome {
        self.service
            .request_pairing_for_run(self.run, request)
            .await
    }

    fn admit(
        &self,
        device_id: &str,
        public_key: &str,
        kind: RemoteKind,
    ) -> Result<Box<dyn Lease>, AdmitRefusal> {
        let inner = Arc::new(
            self.service
                .admit_for_run(self.run, device_id, public_key, kind)?,
        );
        self.leases
            .lock()
            .insert(inner.id().to_owned(), Arc::downgrade(&inner));
        Ok(Box::new(DaemonLease {
            inner,
            leases: Arc::clone(&self.leases),
        }))
    }

    async fn revoke(&self, lease: &dyn Lease) -> Result<(), RevokeFailed> {
        // The frozen host trait erases the lease type; retain only live leases
        // by id so daemon revocation can exclude the requesting session.
        let inner = self
            .leases
            .lock()
            .get(lease.id())
            .and_then(Weak::upgrade)
            .ok_or(RevokeFailed)?;
        self.service.revoke(&inner).await.map_err(|_| RevokeFailed)
    }

    fn report_state(&self, state: RemoteState) {
        self.service.report_state(state);
    }
}

/// One supervisor, even while Remote Control is off. Dropping requests shutdown.
pub(crate) struct Supervisor {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Supervisor {
    /// Joins the host so no relay socket or control session outlives fleetd.
    pub(crate) async fn stop(self) {
        let _ = self.stop.send(());
        if self.task.await.is_err() {
            tracing::error!("Remote Control supervisor failed");
        }
    }
}

/// The host's daemon connector: this data root, the run's remote secret
/// (`Auth.remote`, no controller: the read mirror) and no daemon start.
pub(crate) fn connector(
    home: &std::path::Path,
    secret: Arc<fleet_protocol::handshake::RemoteSecret>,
) -> fleet_client::Connector {
    fleet_client::Connector::new(
        fleet_client::Paths::new(home),
        fleet_client::ConnectOptions::new(fleet_protocol::ClientKind::Remote, "fleetd-remote")
            .remote(secret, None),
    )
}

/// Runs the host while the daemon's Remote Control run is live. `connector`
/// opens the host's own daemon connections (it proves the run's remote
/// secret and never starts a daemon).
pub(crate) fn start(service: Arc<RemoteService>, connector: fleet_client::Connector) -> Supervisor {
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(supervise(service, connector, stopped));
    Supervisor { stop, task }
}

async fn supervise(
    service: Arc<RemoteService>,
    connector: fleet_client::Connector,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut runs = service.run();
    let mut generation = None;
    let mut host: Option<HostHandle> = None;
    loop {
        let next = runs.borrow_and_update().as_ref().map(|run| run.generation);
        if next != generation {
            if let Some(host) = host.take() {
                host.stop().await;
            }
            // A disable, re-enable or sign-in can arrive while the old host drains.
            // Build only the latest identity, without cloning the PKCS#8 bytes.
            if !matches!(stopped.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                break;
            }
            let next = {
                let run = runs.borrow_and_update();
                run.as_ref().map(|run| {
                    (
                        run.generation,
                        DaemonHostEnv::new(Arc::clone(&service), run, connector.clone()),
                    )
                })
            };
            generation = next.as_ref().map(|(generation, _)| *generation);
            if let Some((_, env)) = next {
                match env {
                    Ok(env) => host = Some(Host::start(Arc::new(env))),
                    Err(reason) => service.report_state(RemoteState::Error {
                        reason,
                        detail: None,
                    }),
                }
            }
        }
        tokio::select! {
            biased;
            _ = &mut stopped => break,
            changed = runs.changed() => if changed.is_err() { break; },
        }
    }
    if let Some(host) = host {
        host.stop().await;
    }
}

#[cfg(test)]
#[path = "remote/tests"]
mod tests {
    use crate::test_tempdir as tempfile;

    mod interop;

    use std::{
        panic::AssertUnwindSafe,
        process::Stdio,
        sync::{
            Arc,
            atomic::{AtomicU16, Ordering},
        },
        time::Duration,
    };

    use fleet_core::{
        canopy::CanopySignInResult,
        remote::{RemoteControl, RemoteKind, RemoteState},
    };
    use fleet_daemon::{
        DaemonConfig, DriverRegistry, Kernel, Paths,
        config::CanopyOrigin,
        ctx::{Caller, RequestCtx},
        secrets::sealed::VaultKeys,
    };
    use fleet_proc::Supervisor as ProcessSupervisor;
    use fleet_protocol::{RequestBody, ResponseBody};
    use fleet_relay::{
        DeviceId, DeviceInfo, DeviceKind, Identity, Platform,
        codec::Value,
        handshake::Purpose,
        manager::IncomingSession,
        relay::{self, RelayEvent, RelayHandle, RelayOptions},
        rpc::{
            self, CloseReason, Handler, RemoteError, RequestTimeout, RpcError, RpcHandle,
            RpcOptions,
        },
        testing::{controller::Controller, stub_relay::StubRelay},
    };
    use futures::FutureExt as _;
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        task::{JoinHandle, JoinSet},
    };

    const WAIT: Duration = Duration::from_secs(15);

    struct Provider {
        origin: CanopyOrigin,
        mint_status: Arc<AtomicU16>,
        task: JoinHandle<()>,
    }

    impl Provider {
        async fn start(stub: Arc<StubRelay>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin =
                CanopyOrigin::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
            let mint_status = Arc::new(AtomicU16::new(200));
            let status = Arc::clone(&mint_status);
            let task = tokio::spawn(async move {
                let mut requests = JoinSet::new();
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            requests.spawn(serve(stream, Arc::clone(&stub), Arc::clone(&status)));
                        }
                        Some(result) = requests.join_next(), if !requests.is_empty() => { result.unwrap(); }
                    }
                }
            });
            Self {
                origin,
                mint_status,
                task,
            }
        }
    }

    impl Drop for Provider {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn serve(mut stream: TcpStream, stub: Arc<StubRelay>, mint_status: Arc<AtomicU16>) {
        let mut bytes = Vec::new();
        let (end, length) = loop {
            let mut buffer = [0; 4096];
            let n = stream.read(&mut buffer).await.unwrap();
            if n == 0 {
                return;
            }
            bytes.extend_from_slice(&buffer[..n]);
            if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                let length = headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
                if bytes.len() >= end + 4 + length {
                    break (end, length);
                }
            }
            assert!(bytes.len() < 16_384, "bounded stub request");
        };
        let head = std::str::from_utf8(&bytes[..end]).unwrap();
        let first = head.lines().next().unwrap();
        let (status, body) = if first.starts_with("POST /api/v1/desktop-app/desktop-auth/token ") {
            (
                200,
                json!({"token":"csk_remote_stub_account", "userApiKey":{"id":"remote-key"}, "account":{"id":"remote-person","email":"remote@example.invalid","name":"Remote Person","role":"DEVELOPER"},"organizations":[],"teams":[],"capabilities":[],"enforcedSettings":[]}),
            )
        } else if first.starts_with("DELETE /api/v1/desktop-app/desktop-auth/current-key ") {
            (200, json!({}))
        } else {
            assert!(
                first.starts_with("POST /api/v1/device-relay/token "),
                "unexpected stub route"
            );
            assert!(
                head.to_ascii_lowercase()
                    .contains("authorization: bearer csk_remote_stub_account")
            );
            let request: serde_json::Value =
                serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
            let device = DeviceId::parse(request["deviceId"].as_str().unwrap()).unwrap();
            let status = mint_status.load(Ordering::Relaxed);
            if status == 200 {
                let token = stub.token(&device, None);
                (
                    status,
                    json!({"token":token.token.as_str(),"relayUrl":token.relay_url,"expiresAt":"2030-01-01T00:00:00.000Z"}),
                )
            } else {
                (status, json!({}))
            }
        };
        let body = serde_json::to_vec(&body).unwrap();
        let header = format!(
            "HTTP/1.1 {status} Stub\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(header.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
    }

    struct Observer {
        relay: RelayHandle,
        events: mpsc::Receiver<RelayEvent>,
    }

    impl Observer {
        async fn start(stub: &StubRelay) -> Self {
            let identity = Identity::from_pkcs8(&Identity::generate_pkcs8().unwrap()).unwrap();
            let device = DeviceInfo {
                device_id: identity.device_id(),
                public_key: *identity.public_key(),
                name: "Presence observer".to_owned(),
                platform: Platform::current(),
                app_version: "test".to_owned(),
                kind: Some(DeviceKind::Browser),
                accepts_remote_control: false,
            };
            let tokens = stub.token_source(&device.device_id, device.kind);
            let (relay, events) = relay::connect(
                RelayOptions {
                    tls: Arc::new(fleet_oauth::http::tls_config().unwrap().clone()),
                    allow_loopback: true,
                    device,
                },
                tokens,
            );
            let mut observer = Self { relay, events };
            let event = observer
                .until(|event| matches!(event, RelayEvent::Ready { .. }))
                .await;
            let RelayEvent::Ready { peers, .. } = event else {
                unreachable!()
            };
            assert!(peers.is_empty(), "disabled host has no relay presence");
            observer
        }

        async fn until(&mut self, mut matches: impl FnMut(&RelayEvent) -> bool) -> RelayEvent {
            tokio::time::timeout(WAIT, async {
                loop {
                    let event = self.events.recv().await.expect("relay event");
                    if matches(&event) {
                        return event;
                    }
                }
            })
            .await
            .expect("relay presence change")
        }

        async fn online(&mut self) -> DeviceInfo {
            let event = self.until(|event| matches!(event, RelayEvent::PeerOnline(device) if device.name == "Fleet test host")).await;
            let RelayEvent::PeerOnline(device) = event else {
                unreachable!()
            };
            assert!(device.accepts_remote_control);
            assert_eq!(device.kind, None);
            device
        }

        async fn offline(&mut self, device: &DeviceId) {
            self.until(|event| matches!(event, RelayEvent::PeerOffline(id) if id == device))
                .await;
        }
    }

    impl Drop for Observer {
        fn drop(&mut self) {
            self.relay.shutdown();
        }
    }

    struct Rig {
        kernel: Arc<Kernel>,
        host: Option<super::Supervisor>,
        provider: Provider,
        stub: Arc<StubRelay>,
        observer: Observer,
        _temp: tempfile::TempDir,
    }

    impl Rig {
        async fn new() -> Self {
            let stub = Arc::new(StubRelay::start().await.unwrap());
            let provider = Provider::start(Arc::clone(&stub)).await;
            let temp = tempfile::tempdir().unwrap();
            let config = DaemonConfig {
                canopy_origin: provider.origin.clone(),
                vault_keys: VaultKeys::Ephemeral,
                ..DaemonConfig::default()
            };
            let kernel = fleet_daemon::test_support::open(
                Paths::new(temp.path()),
                config,
                DriverRegistry::new(),
                ProcessSupervisor::new(),
            )
            .await
            .unwrap();
            let host = super::start(
                kernel.remote_control(),
                super::connector(&kernel.deps.paths.home, kernel.remote_secret()),
            );
            let observer = Observer::start(&stub).await;
            Self {
                _temp: temp,
                kernel,
                host: Some(host),
                provider,
                stub,
                observer,
            }
        }

        async fn call(&self, request: RequestBody) -> ResponseBody {
            let mut person = RequestCtx::internal();
            person.caller = Caller::Person;
            Box::pin(self.kernel.handle(&person, request))
                .await
                .unwrap()
        }

        async fn sign_in(&self) {
            let ResponseBody::CanopySignInStarted(started) =
                self.call(RequestBody::StartCanopySignIn).await
            else {
                panic!("sign-in start");
            };
            let state = started
                .authorize_url
                .split('&')
                .find_map(|part| {
                    part.strip_prefix("state=")
                        .or_else(|| part.split_once("?state=").map(|(_, state)| state))
                })
                .unwrap();
            let response = self
                .call(RequestBody::FinishCanopySignIn {
                    attempt: started.attempt,
                    callback_url: format!(
                        "{}?code=remote-test-code&state={state}",
                        started.redirect_uri
                    ),
                })
                .await;
            assert!(matches!(
                response,
                ResponseBody::CanopySignInResult(CanopySignInResult::SignedIn { .. })
            ));
        }

        async fn set_enabled(&self, enabled: bool) {
            let result = self
                .call(RequestBody::SetRemoteControl {
                    enabled: Some(enabled),
                    name: Some("Fleet test host".to_owned()),
                })
                .await;
            assert!(matches!(result, ResponseBody::RemoteControl(_)));
        }

        async fn enable(&mut self) -> DeviceInfo {
            self.sign_in().await;
            self.set_enabled(true).await;
            self.observer.online().await
        }

        async fn state(&self) -> RemoteControl {
            let ResponseBody::RemoteControl(state) = self.call(RequestBody::GetRemoteControl).await
            else {
                panic!("Remote Control state");
            };
            state
        }

        async fn pending(&self) -> fleet_core::remote::RemotePairingRequest {
            tokio::time::timeout(WAIT, async {
                loop {
                    if let Some(pending) = self.state().await.pairing.pending.into_iter().next() {
                        return pending;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("pending pairing request")
        }

        async fn pair(&self, controller: &Controller, device: &DeviceInfo, approve: bool) {
            let incoming = controller
                .connect_raw(device.device_id.clone(), Purpose::Pair, None)
                .await
                .unwrap();
            let sas = incoming.sas.clone();
            let (rpc, _) = rpc_session(incoming);
            ask(&rpc, "session.hello", hello(controller.kind()))
                .await
                .unwrap();
            let request = ask(
                &rpc,
                "pair.request",
                Value::object([
                    ("name", Value::String("Test browser".to_owned())),
                    ("platform", Value::String("linux".to_owned())),
                ]),
            );
            let decide = async {
                let pending = self.pending().await;
                assert_eq!(pending.controller_name, "Test browser");
                let kind = if controller.kind() == DeviceKind::Hosted {
                    RemoteKind::Hosted
                } else {
                    RemoteKind::Browser
                };
                assert_eq!(pending.kind, kind);
                // Do not include the SAS in assertion failure output.
                assert!(
                    pending.code == sas,
                    "controller and person see the same SAS"
                );
                self.call(RequestBody::DecideRemotePairing {
                    request: pending.request,
                    approve,
                })
                .await;
            };
            let (result, ()) = tokio::join!(request, decide);
            let answer = result.unwrap();
            assert_eq!(answer.get("approved"), Some(&Value::Bool(approve)));
            assert_eq!(
                answer.get("name").and_then(Value::as_str),
                Some("Fleet test host")
            );
            assert_eq!(
                answer.get("platform").and_then(Value::as_str),
                Some(Platform::current().as_str())
            );
            let pins = self.state().await.devices;
            assert_eq!(
                pins.iter()
                    .any(|pin| pin.device == controller.device_id().as_str()),
                approve
            );
            rpc.close(CloseReason::Closed);
        }

        async fn finish(mut self) {
            self.host.take().unwrap().stop().await;
            self.kernel.shutdown().await;
            self.observer.relay.shutdown_gracefully().await;
        }
    }

    struct Events(mpsc::Sender<Value>);
    impl Handler for Events {
        fn request(
            &self,
            method: String,
            _params: Value,
        ) -> impl std::future::Future<Output = Result<Value, RemoteError>> + Send {
            std::future::ready(Err(RemoteError::unknown_method(&method)))
        }
        fn event(&self, name: String, payload: Value) {
            if name == "session.ended" {
                self.0.try_send(payload).unwrap();
            }
        }
    }

    fn rpc_session(incoming: IncomingSession) -> (RpcHandle, mpsc::Receiver<Value>) {
        let (events, receiver) = mpsc::channel(8);
        (
            rpc::spawn(
                incoming.secure_session,
                incoming.inbound,
                Events(events),
                RpcOptions::default(),
            ),
            receiver,
        )
    }

    async fn ask(rpc: &RpcHandle, method: &str, params: Value) -> Result<Value, RpcError> {
        rpc.request(method, params, RequestTimeout::After(WAIT))
            .await
    }

    fn hello(kind: DeviceKind) -> Value {
        let web: serde_json::Value = serde_json::from_str(include_str!(
            "../../fleet-remote/tests/integration/fixtures/canopy/web-controller.json"
        ))
        .unwrap();
        json!({
            "version": {"protocolVersion": web["REMOTE_PROTOCOL_VERSION"], "appVersion": "test"},
            "controller": {"kind": kind.as_str(), "minVersion": web["WEB_CONTROLLER_MIN_PROTOCOL_VERSION"]}
        }).into()
    }

    async fn control(
        controller: &Controller,
        device: &DeviceInfo,
    ) -> (RpcHandle, mpsc::Receiver<Value>) {
        let incoming = controller
            .connect_raw(
                device.device_id.clone(),
                Purpose::Control,
                Some(device.public_key),
            )
            .await
            .unwrap();
        let (rpc, events) = rpc_session(incoming);
        ask(&rpc, "session.hello", hello(controller.kind()))
            .await
            .unwrap();
        (rpc, events)
    }

    #[tokio::test]
    async fn enable_announces_presence_disable_closes_socket_and_reenable_restarts() {
        let mut rig = Rig::new().await;
        assert_eq!(rig.state().await.state, RemoteState::Off);
        let device = rig.enable().await;
        let first_generation = rig
            .kernel
            .remote_control()
            .run()
            .borrow()
            .as_ref()
            .unwrap()
            .generation;
        rig.set_enabled(false).await;
        rig.observer.offline(&device.device_id).await;
        rig.set_enabled(true).await;
        let next = rig.observer.online().await;
        assert_eq!(next.device_id, device.device_id);
        assert_ne!(
            rig.kernel
                .remote_control()
                .run()
                .borrow()
                .as_ref()
                .unwrap()
                .generation,
            first_generation
        );
        rig.finish().await;
    }

    #[tokio::test]
    async fn person_approves_or_declines_code_pairing_and_only_approval_pins() {
        let mut rig = Rig::new().await;
        let device = rig.enable().await;
        for approve in [false, true] {
            let controller = Controller::new(&rig.stub, DeviceKind::Browser)
                .await
                .unwrap();
            rig.pair(&controller, &device, approve).await;
        }
        rig.finish().await;
    }

    #[test]
    fn slack_reply_after_local_activity() {
        use fleet_protocol::Page;
        use fleet_relay::codec::{read, write};
        use fleet_remote::env::slack_page;
        let empty = Page {
            items: vec![],
            next: Some("7".into()),
        };
        let blank = slack_page(empty).unwrap().to_json();
        assert_eq!(blank["before"], 7, "Empty cursor");
        let row = |order: u64, role: &str| {
            serde_json::from_value(json!({"id":fleet_core::ItemId::new(),"order":order,
                "body":{"type":"message","role":role,"content":[{"type":"text","text":role}]}}))
            .unwrap()
        };
        let items = vec![
            ("msg".into(), row(2, "user")),
            ("reply".into(), row(3, "assistant")),
        ];
        let bytes = write(&slack_page(Page::last(items)).unwrap()).unwrap();
        let page = read(&bytes).unwrap().to_json();
        assert_eq!(page["messages"][0]["role"], "user");
        assert_eq!(page["messages"][0]["id"], "msg", "Wire prompt");
        assert_eq!(page["messages"][1]["blocks"][0]["text"], "assistant");
    }

    #[tokio::test]
    async fn install_id_matches_daemon_and_removal_ends_session_then_refuses_handshake() {
        use fleet_core::remote::MessagingChannel;
        use fleet_relay::{DeviceKind::Hosted, delegation::FirstPartyClient::Slack};
        let mut rig = Rig::new().await;
        let device = rig.enable().await;
        // The install id is a hosted channel only (Canopy's browser allowlist
        // does not list it), so a paired hosted root reads it.
        let controller = Controller::new(&rig.stub, DeviceKind::Hosted)
            .await
            .unwrap();
        rig.pair(&controller, &device, true).await;
        let (rpc, mut events) = control(&controller, &device).await;
        let expected = rig
            .kernel
            .remote_control()
            .run()
            .borrow()
            .as_ref()
            .unwrap()
            .install_id
            .clone();
        let result = ask(
            &rpc,
            "ipc.invoke",
            Value::object([
                (
                    "channel",
                    Value::String("remote-control:install-id".to_owned()),
                ),
                ("args", Value::Array(vec![])),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(
            result.get("installId").and_then(Value::as_str),
            Some(expected.as_str())
        );
        let state = rig.state().await;
        assert_eq!(state.sessions.len(), 1);
        assert_eq!(state.sessions[0].device, controller.device_id().as_str());
        let child = Controller::new(&rig.stub, Hosted).await.unwrap();
        let expiry = fleet_core::Timestamp::now().as_millis().unsigned_abs() + 60_000;
        let claim = controller.delegate_for(*child.public_key(), expiry, Some(Slack));
        let peer = device.device_id.clone();
        let incoming = child
            .connect_raw_with_delegation(peer, Purpose::Control, None, json!(claim))
            .await
            .unwrap();
        let (slack, mut notices) = rpc_session(incoming);
        let greeting = ask(&slack, "session.hello", hello(child.kind()));
        greeting.await.unwrap();
        let mut command = json!({"channel":"chat:command","args":[{"schemaVersion":1,
            "commandId":"one","projectId":"app-advisor","worktreeId":"slack-conversations",
            "command":{"type":"chat.send_message","chatId":"thread","userMessageId":"m","text":"hi"}}]});
        let check = async |params: Value, reason: &str| {
            let reply = ask(&slack, "ipc.invoke", params).await.unwrap();
            let want = json!({"commandId":"one","revision":0,"outcome":"rejected","reason":reason});
            assert_eq!(reply.to_json(), want);
        };
        let off = "This computer isn't listening for Slack mentions yet.";
        check(command.clone().into(), off).await;
        let target = json!({"scope":"channel","channel":"slack","enabled":true,
            "worktree":fleet_core::WorktreeId::new()});
        let change = serde_json::from_value(target.clone()).unwrap();
        rig.call(RequestBody::SetRemoteMessaging(change)).await;
        let svc = rig.kernel.remote_control();
        let run = svc.run().borrow().as_ref().unwrap().generation;
        let active = |run| svc.messaging_active_for_run(run, MessagingChannel::Slack);
        assert!(active(run));
        assert!(!active(run.wrapping_sub(1)), "stale host accepted Slack");
        let read = async |channel: &str, args: serde_json::Value| {
            let params = json!({"channel":channel,"args":args});
            ask(&slack, "ipc.invoke", params.into()).await
        };
        for channel in [
            "app-advisor:slack-turn-status",
            "app-advisor:messaging-turn-status",
        ] {
            let args = json!([{"chatId":"thread","userMessageId":"m"}]);
            let reply = read(channel, args.clone()).await.unwrap();
            assert_eq!(reply.to_json(), json!({"state":"not_found"}));
            let extra = json!([args[0], {}]);
            assert!(read(channel, extra).await.is_err(), "Extra argument");
        }
        let page = "chat:get-transcript-page";
        let args = json!([{"chatId":"thread","worktreeId":target["worktree"],"projectId":"other"}]);
        assert!(read(page, args).await.is_err(), "Page project");
        let missing = "Slack target worktree is not available on this computer.";
        check(command.clone().into(), missing).await;
        command["args"][0]["command"]["model"] = json!("other");
        check(command.into(), "Invalid Slack message.").await;
        rig.call(RequestBody::RemoveRemoteDevice {
            device: controller.device_id().to_string(),
        })
        .await;
        let notice = tokio::time::timeout(WAIT, notices.recv());
        let notice = notice.await.unwrap().unwrap();
        let reason = notice.get("reason").and_then(Value::as_str);
        assert_eq!(reason, Some("revoked"), "Slack revocation");
        tokio::time::timeout(WAIT, slack.closed()).await.unwrap();
        let ended = tokio::time::timeout(WAIT, events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ended.get("reason").and_then(Value::as_str), Some("revoked"));
        tokio::time::timeout(WAIT, rpc.closed()).await.unwrap();
        let error = controller
            .connect_raw(device.device_id.clone(), Purpose::Control, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.abort_message(),
            Some("This computer has not allowed that device.")
        );
        assert_eq!(
            rig.state().await.devices,
            [] as [fleet_core::remote::RemoteDevice; 0]
        );
        rig.finish().await;
    }

    #[tokio::test]
    async fn unpaired_hosted_control_is_refused_and_hosted_pairing_is_admitted() {
        // O17: Canopy web's agents (`hosted`) are served. They may open a
        // pairing session (the person still decides each code request), but
        // an unpaired hosted controller gets no control session.
        let mut rig = Rig::new().await;
        let device = rig.enable().await;
        let controller = Controller::new(&rig.stub, DeviceKind::Hosted)
            .await
            .unwrap();
        let error = controller
            .connect_raw(device.device_id.clone(), Purpose::Control, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.abort_message(),
            Some("This computer has not allowed that device.")
        );
        let pairing = controller
            .connect_raw(device.device_id.clone(), Purpose::Pair, None)
            .await;
        assert!(pairing.is_ok(), "a hosted pairing handshake is admitted");
        drop(pairing);
        assert_eq!(
            rig.state().await.pairing.pending,
            [] as [fleet_core::remote::RemotePairingRequest; 0]
        );
        rig.finish().await;
    }

    #[tokio::test]
    async fn signout_and_expired_account_close_the_host() {
        for expired in [false, true] {
            let mut rig = Rig::new().await;
            let device = rig.enable().await;
            if expired {
                rig.provider.mint_status.store(401, Ordering::Relaxed);
                rig.stub.drop_device(&device.device_id);
                // The first offline is the forced disconnect. Wait for the run
                // to end after reconnect mints with the now rejected account key.
                tokio::time::timeout(WAIT, async {
                    while rig.kernel.remote_control().run().borrow().is_some() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(rig.state().await.state, RemoteState::SignedOut);
            } else {
                rig.call(RequestBody::CanopySignOut(None)).await;
            }
            rig.observer.offline(&device.device_id).await;
            rig.finish().await;
        }
    }

    #[tokio::test]
    async fn pair_revoke_preserves_reply_and_lease_drop_deregisters_sessions() {
        let mut rig = Rig::new().await;
        let device = rig.enable().await;
        let controller = Controller::new(&rig.stub, DeviceKind::Browser)
            .await
            .unwrap();
        rig.pair(&controller, &device, true).await;
        let (first, mut first_events) = control(&controller, &device).await;
        let (second, _) = control(&controller, &device).await;
        let answer = ask(
            &second,
            "pair.revoke",
            Value::object([] as [(&str, Value); 0]),
        )
        .await
        .unwrap();
        assert_eq!(answer.get("revoked"), Some(&Value::Bool(true)));
        let ended = tokio::time::timeout(WAIT, first_events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ended.get("reason").and_then(Value::as_str), Some("revoked"));
        tokio::time::timeout(WAIT, first.closed()).await.unwrap();
        tokio::time::timeout(WAIT, second.closed()).await.unwrap();
        tokio::time::timeout(WAIT, async {
            while !rig.state().await.sessions.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        rig.finish().await;
    }

    #[tokio::test]
    async fn shutdown_request_ends_control_session_before_rpc_and_process_exit() {
        let stub = Arc::new(StubRelay::start().await.unwrap());
        let provider = Provider::start(Arc::clone(&stub)).await;
        let temp = tempfile::Builder::new()
            .prefix("fl.")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::write(
            temp.path().join("config.toml"),
            format!(
                "[daemon]\nidle_exit_after = 30\n[canopy]\norigin = {}\n",
                serde_json::to_string(provider.origin.as_str()).unwrap()
            ),
        )
        .unwrap();
        // The verification sequence builds fleetd before running these tests.
        let executable = std::env::current_exe().unwrap();
        let binary = executable
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("fleetd");
        assert!(
            binary.is_file(),
            "Run cargo build -p fleetd before this test."
        );
        let mut child = tokio::process::Command::new(binary)
            .arg("--home")
            .arg(temp.path())
            .arg("--detach")
            .args(["--log-level", "warn"])
            .env("FLEET_VAULT_KEYS", "ephemeral")
            .env("TOKIO_WORKER_THREADS", "2")
            .env_remove("FLEET_LOG")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let paths = fleet_client::Paths::new(temp.path());
        let options =
            fleet_client::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "shutdown-test");
        let result = AssertUnwindSafe(async {
            let client = tokio::time::timeout(Duration::from_secs(300), async {
                loop {
                    assert!(
                        child.try_wait().unwrap().is_none(),
                        "fleetd exited during startup"
                    );
                    if let Ok(client) = fleet_client::Client::connect_with(&paths, &options).await {
                        break client;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let mut observer = Observer::start(&stub).await;
            let started = client.start_canopy_sign_in().await.unwrap();
            let state = started
                .authorize_url
                .split('&')
                .find_map(|part| {
                    part.strip_prefix("state=")
                        .or_else(|| part.split_once("?state=").map(|(_, state)| state))
                })
                .unwrap();
            let signed_in = client
                .finish_canopy_sign_in(
                    started.attempt,
                    format!(
                        "{}?code=remote-test-code&state={state}",
                        started.redirect_uri
                    ),
                )
                .await
                .unwrap();
            assert!(matches!(signed_in, CanopySignInResult::SignedIn { .. }));
            client
                .set_remote_control(Some(true), Some("Fleet test host".to_owned()))
                .await
                .unwrap();
            let device = observer.online().await;
            let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
            let pairing =
                controller.pair_by_code(device.device_id.clone(), "Test browser", Platform::Linux);
            let decide = async {
                let pending = tokio::time::timeout(WAIT, async {
                    loop {
                        if let Some(request) = client
                            .get_remote_control()
                            .await
                            .unwrap()
                            .pairing
                            .pending
                            .into_iter()
                            .next()
                        {
                            break request;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                client
                    .decide_remote_pairing(pending.request, true)
                    .await
                    .unwrap();
            };
            let (paired, ()) = tokio::join!(pairing, decide);
            assert!(paired.unwrap().approved);
            let key = Some(device.public_key);
            let mut raw = controller
                .connect_raw(device.device_id.clone(), Purpose::Control, key)
                .await
                .unwrap();
            let (forward, inbound) = mpsc::channel(8);
            let (rpc, mut events) = rpc_session(IncomingSession { inbound, ..raw });
            tokio::spawn(async move {
                while let Some(frame) = raw.inbound.recv().await {
                    if matches!(frame, rpc::Inbound::Closed(_))
                        || forward.send(frame).await.is_err()
                    {
                        break;
                    }
                }
            });
            ask(&rpc, "session.hello", hello(controller.kind()))
                .await
                .unwrap();

            // A process exit must preserve the final event from its real Shutdown path.
            client.shutdown().await.unwrap();
            let close_reason = tokio::time::timeout(WAIT, rpc.closed()).await.unwrap();
            assert!(
                tokio::time::timeout(WAIT, child.wait())
                    .await
                    .unwrap()
                    .unwrap()
                    .success()
            );
            let ended = events
                .try_recv()
                .expect("session.ended must precede RPC close and process exit");
            assert_eq!(close_reason, CloseReason::PeerClosed);
            assert_eq!(
                ended.get("reason").and_then(Value::as_str),
                Some("disconnected")
            );
            observer.offline(&device.device_id).await;
            observer.relay.shutdown_gracefully().await;
        })
        .catch_unwind()
        .await;
        // A failed setup must also stop this daemon through its own API.
        if let Ok(client) = fleet_client::Client::connect_with(&paths, &options).await {
            let _ = client.shutdown().await;
        }
        tokio::time::timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap();
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn shutdown_request_drains_host_before_kernel_and_final_rpc_close() {
        let mut rig = Rig::new().await;
        let server = fleet_daemon::server::Server::bind(
            Arc::clone(&rig.kernel),
            fleet_daemon::server::ServerOptions::default(),
        )
        .await
        .unwrap();
        let host = rig.host.take().unwrap();
        let (drain_started, draining) = tokio::sync::oneshot::channel();
        let (allow_drain, wait_to_drain) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(server.run_with_pre_shutdown(async move {
            drain_started.send(()).unwrap();
            wait_to_drain.await.unwrap();
            host.stop().await;
        }));
        let client = fleet_client::Client::connect_with(
            &fleet_client::Paths::new(&rig.kernel.deps.paths.home),
            &fleet_client::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "shutdown-test"),
        )
        .await
        .unwrap();
        let device = rig.enable().await;
        let controller = Controller::new(&rig.stub, DeviceKind::Browser)
            .await
            .unwrap();
        rig.pair(&controller, &device, true).await;
        let (rpc, mut events) = control(&controller, &device).await;
        client.shutdown().await.unwrap();
        tokio::time::timeout(WAIT, draining)
            .await
            .unwrap()
            .expect("Shutdown skipped the host drain before kernel shutdown");
        // Hold the host drain open to expose kernel shutdown that starts too early.
        assert!(
            !rig.kernel.is_shutting_down(),
            "kernel shutdown started before the host drained"
        );
        allow_drain.send(()).unwrap();
        tokio::time::timeout(WAIT, rpc.closed()).await.unwrap();
        let ended = events
            .try_recv()
            .expect("session.ended must precede RPC close");
        assert_eq!(
            ended.get("reason").and_then(Value::as_str),
            Some("disconnected")
        );
        tokio::time::timeout(WAIT, serving)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(rig.kernel.is_shutting_down());
        rig.observer.offline(&device.device_id).await;
        rig.observer.relay.shutdown_gracefully().await;
    }

    #[tokio::test]
    async fn shutdown_request_does_not_wait_forever_for_pre_shutdown_hook() {
        let mut rig = Rig::new().await;
        rig.host.take().unwrap().stop().await;
        let server = fleet_daemon::server::Server::bind(
            Arc::clone(&rig.kernel),
            fleet_daemon::server::ServerOptions {
                shutdown_grace: Duration::from_millis(50),
                ..fleet_daemon::server::ServerOptions::default()
            },
        )
        .await
        .unwrap();
        let (entered, hook_started) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(server.run_with_pre_shutdown(async move {
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        let client = fleet_client::Client::connect_with(
            &fleet_client::Paths::new(&rig.kernel.deps.paths.home),
            &fleet_client::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "shutdown-test"),
        )
        .await
        .unwrap();
        client.shutdown().await.unwrap();
        tokio::time::timeout(WAIT, hook_started)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, serving)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(rig.kernel.is_shutting_down());
        rig.observer.relay.shutdown_gracefully().await;
    }

    #[tokio::test]
    async fn supervisor_shutdown_ends_control_session_and_closes_presence() {
        let mut rig = Rig::new().await;
        let device = rig.enable().await;
        let controller = Controller::new(&rig.stub, DeviceKind::Browser)
            .await
            .unwrap();
        rig.pair(&controller, &device, true).await;
        let (rpc, mut events) = control(&controller, &device).await;
        rig.host.take().unwrap().stop().await;
        let ended = tokio::time::timeout(WAIT, events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ended.get("reason").and_then(Value::as_str),
            Some("disconnected")
        );
        tokio::time::timeout(WAIT, rpc.closed()).await.unwrap();
        rig.observer.offline(&device.device_id).await;
        rig.kernel.shutdown().await;
        rig.observer.relay.shutdown_gracefully().await;
    }
}
