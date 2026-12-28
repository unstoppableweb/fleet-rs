#![expect(
    clippy::unwrap_used,
    reason = "Security contract fixtures and helpers fail immediately on invalid setup."
)]

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use fleet_core::{
    Timestamp, WorktreeId,
    remote::{
        AdmitRefusal, LeaseEnd, MessagingChannel, MintFailure, PairingOutcome, PairingRequest,
        PinRecord, RemoteKind, RemoteMessaging, RemoteState,
    },
};
use fleet_relay::{
    DeviceKind, Identity, Platform,
    codec::Value,
    handshake::Purpose,
    manager::{ConnectError, IncomingSession},
    rpc::{
        self, CloseReason, Handler, RemoteError, RequestTimeout, RpcError, RpcHandle, RpcOptions,
    },
    testing::{controller::Controller, stub_relay::StubRelay},
};
use fleet_remote::{
    HOST_PROTOCOL_VERSION, Host, HostEnv, HostHandle, Lease, MintedToken, RelayTrust, RevokeFailed,
};
use tokio::sync::{mpsc, watch};

struct Env {
    stub: Arc<StubRelay>,
    identity: Arc<Identity>,
    name: watch::Sender<String>,
    pins: Arc<Mutex<HashMap<String, PinRecord>>>,
    requests: Mutex<Vec<PairingRequest>>,
    outcome: watch::Sender<Option<PairingOutcome>>,
    end: watch::Sender<Option<LeaseEnd>>,
    // A lease end that only `Lease::end` reports: the daemon has ended the
    // lease, and its notification has not reached the host yet.
    quiet_end: watch::Sender<Option<LeaseEnd>>,
    // While true, `revoke` removes the pin and then waits before it answers.
    revoke_hold: watch::Sender<bool>,
    revoke_done: watch::Sender<()>,
    states: Mutex<Vec<RemoteState>>,
    admission_refused: AtomicBool,
    revoke_failed: AtomicBool,
    pending: AtomicUsize,
    pin_reads: AtomicUsize,
    remove_at_admit: AtomicBool,
    admitted: Mutex<Vec<Admitted>>,
    daemon_connector: Mutex<Option<fleet_client::Connector>>,
    daemon_calls: AtomicUsize,
    messaging_checks: Mutex<Vec<(MessagingChannel, bool)>>,
    slack_hold: watch::Sender<bool>,
}

struct Admitted {
    id: String,
    device: String,
    end: watch::Sender<Option<LeaseEnd>>,
}

struct TestLease {
    current: Box<dyn Fn() -> bool + Send + Sync>,
    id: String,
    end: watch::Receiver<Option<LeaseEnd>>,
    revoked: watch::Receiver<Option<LeaseEnd>>,
    quiet: watch::Receiver<Option<LeaseEnd>>,
}
impl Lease for TestLease {
    fn pin_current(&self) -> bool {
        (self.current)()
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn ended(&self) -> std::pin::Pin<Box<dyn Future<Output = LeaseEnd> + Send + '_>> {
        Box::pin(async {
            async fn ended(mut end: watch::Receiver<Option<LeaseEnd>>) -> LeaseEnd {
                loop {
                    if let Some(reason) = *end.borrow_and_update() {
                        return reason;
                    }
                    end.changed().await.expect("lease end sender dropped");
                }
            }
            tokio::select! {
                reason = ended(self.end.clone()) => reason,
                reason = ended(self.revoked.clone()) => reason,
            }
        })
    }
    fn end(&self) -> Option<LeaseEnd> {
        (*self.end.borrow())
            .or(*self.revoked.borrow())
            .or(*self.quiet.borrow())
    }
}
struct Pending<'a>(&'a AtomicUsize);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl HostEnv for Env {
    fn read_slack(
        &self,
        _owner: &str,
        _chat: &str,
        _message: &str,
        _open: impl Fn() -> bool + Send + Sync,
    ) -> impl Future<Output = Result<fleet_remote::env::SlackReply, &'static str>> + Send {
        let reply = Value::object([("state", Value::from("not_found"))]);
        let access: fleet_remote::env::SlackAccess = Arc::new(|| true);
        std::future::ready(Ok((reply, access)))
    }

    fn identity(&self) -> Arc<Identity> {
        Arc::clone(&self.identity)
    }
    fn name(&self) -> watch::Receiver<String> {
        self.name.subscribe()
    }
    fn install_id(&self) -> String {
        "stable-test-install".to_owned()
    }
    fn relay_trust(&self) -> RelayTrust {
        RelayTrust {
            tls: Arc::new(
                rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .expect("configure test TLS protocol versions")
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
            ),
            allow_loopback: true,
        }
    }
    fn mint_token(&self) -> impl Future<Output = Result<MintedToken, MintFailure>> + Send {
        let token = self.stub.token(&self.identity.device_id(), None);
        std::future::ready(Ok(MintedToken {
            token: token.token,
            relay_url: token.relay_url,
            expires_at: Timestamp::now(),
        }))
    }
    async fn deliver_slack(
        &self,
        _owner: &str,
        _id: &str,
        _command: &Value,
        _active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> Result<Value, &'static str> {
        self.pending.fetch_add(1, Ordering::SeqCst);
        let _guard = Pending(&self.pending);
        let mut hold = self.slack_hold.subscribe();
        let _ = hold.wait_for(|held| !*held).await;
        Err("This computer isn't listening for Slack mentions yet.")
    }
    fn messaging_active(&self, channel: MessagingChannel) -> bool {
        let mut settings = RemoteMessaging::default();
        let slack = settings
            .channels
            .entry(MessagingChannel::Slack.as_str().to_owned())
            .or_default();
        slack.enabled = true;
        slack.worktree = Some(WorktreeId::new());
        let active = settings.active(channel);
        self.messaging_checks
            .lock()
            .expect("messaging checks lock")
            .push((channel, active));
        active
    }
    fn pinned(&self, device_id: &str) -> Option<PinRecord> {
        self.pin_reads.fetch_add(1, Ordering::SeqCst);
        self.pins
            .lock()
            .expect("pin map lock poisoned")
            .get(device_id)
            .cloned()
    }
    fn pinned_by_key(&self, public_key: &str) -> Option<PinRecord> {
        self.pins
            .lock()
            .expect("pin map lock poisoned")
            .values()
            .find(|pin| pin.public_key == public_key)
            .cloned()
    }
    fn pair_by_proof(
        &self,
        _request: PairingRequest,
        _transcript: [u8; 32],
        _proof: String,
    ) -> impl Future<Output = PairingOutcome> + Send {
        // No pairing window in this fake: every proof is refused unasked.
        std::future::ready(PairingOutcome::Declined)
    }
    fn daemon(&self) -> fleet_client::Connector {
        self.daemon_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(connector) = self
            .daemon_connector
            .lock()
            .expect("daemon connector lock")
            .as_ref()
        {
            return connector.clone();
        }
        // Authorization-only tests need no running daemon.
        fleet_client::Connector::new(
            fleet_client::Paths::new("/nonexistent-fleet-home"),
            fleet_client::ConnectOptions::new(
                fleet_protocol::ClientKind::Remote,
                "fleet-remote-test",
            ),
        )
    }
    async fn request_pairing(&self, request: PairingRequest) -> PairingOutcome {
        self.requests
            .lock()
            .expect("pairing request lock poisoned")
            .push(request.clone());
        self.pending.fetch_add(1, Ordering::SeqCst);
        let _guard = Pending(&self.pending);
        let mut outcome = self.outcome.subscribe();
        let decision = loop {
            if let Some(outcome) = *outcome.borrow_and_update() {
                break outcome;
            }
            outcome
                .changed()
                .await
                .expect("pairing outcome sender dropped");
        };
        if decision == PairingOutcome::Approved {
            self.pins.lock().expect("pin map lock poisoned").insert(
                request.device_id.clone(),
                PinRecord {
                    device_id: request.device_id,
                    public_key: request.public_key,
                    name: request.name,
                    platform: request.platform,
                    kind: request.kind,
                    paired_at: Timestamp::now(),
                    // The fake env does not model accounts.
                    account: None,
                },
            );
        }
        decision
    }
    fn admit(
        &self,
        peer: &str,
        key: &str,
        kind: RemoteKind,
    ) -> Result<Box<dyn Lease>, AdmitRefusal> {
        if self.remove_at_admit.load(Ordering::SeqCst) {
            self.pins
                .lock()
                .expect("pin map lock poisoned")
                .remove(peer);
        }
        if self.admission_refused.load(Ordering::SeqCst)
            || !self
                .pins
                .lock()
                .expect("pin map lock poisoned")
                .get(peer)
                .is_some_and(|pin| pin.public_key == key && pin.kind == kind)
        {
            return Err(AdmitRefusal::NotPaired);
        }
        let mut admitted = self.admitted.lock().expect("admitted lock");
        let id = format!("test-lease-{}", admitted.len());
        let (end, revoked) = watch::channel(None);
        admitted.push(Admitted {
            id: id.clone(),
            device: peer.to_owned(),
            end,
        });
        let (pins, device, key) = (self.pins.clone(), peer.to_owned(), key.to_owned());
        Ok(Box::new(TestLease {
            current: Box::new(move || {
                pins.lock().unwrap().get(&device).is_some_and(|pin| {
                    pin.public_key == key && pin.kind == kind && pin.device_id == device
                })
            }),
            id,
            end: self.end.subscribe(),
            revoked,
            quiet: self.quiet_end.subscribe(),
        }))
    }
    fn revoke(&self, lease: &dyn Lease) -> impl Future<Output = Result<(), RevokeFailed>> + Send {
        let admitted = self.admitted.lock().expect("admitted lock");
        let source = admitted
            .iter()
            .find(|entry| entry.id == lease.id())
            .expect("admitted lease");
        self.pins
            .lock()
            .expect("pin map lock poisoned")
            .remove(&source.device);
        for entry in admitted
            .iter()
            .filter(|entry| entry.device == source.device && entry.id != source.id)
        {
            entry.end.send_replace(Some(LeaseEnd::Revoked));
        }
        let result = if self.revoke_failed.load(Ordering::SeqCst) {
            Err(RevokeFailed)
        } else {
            Ok(())
        };
        let mut hold = self.revoke_hold.subscribe();
        let done = self.revoke_done.clone();
        let removal = tokio::spawn(async move {
            hold.wait_for(|held| !*held)
                .await
                .map_err(|_| RevokeFailed)?;
            done.send_replace(());
            result
        });
        async move { removal.await.map_err(|_| RevokeFailed)? }
    }
    fn report_state(&self, state: RemoteState) {
        self.states
            .lock()
            .expect("reported state lock poisoned")
            .push(state);
    }
}

async fn setup() -> (Arc<Env>, HostHandle, Controller) {
    setup_kind(DeviceKind::Browser).await
}
async fn setup_kind(kind: DeviceKind) -> (Arc<Env>, HostHandle, Controller) {
    let stub = Arc::new(StubRelay::start().await.expect("start stub relay"));
    let env = Arc::new(Env {
        stub,
        identity: Arc::new(
            Identity::from_pkcs8(&Identity::generate_pkcs8().expect("generate host identity"))
                .expect("load generated host identity"),
        ),
        name: watch::channel("Fleet host".to_owned()).0,
        pins: Arc::default(),
        requests: Mutex::default(),
        outcome: watch::channel(Some(PairingOutcome::Approved)).0,
        end: watch::channel(None).0,
        quiet_end: watch::channel(None).0,
        revoke_hold: watch::channel(false).0,
        revoke_done: watch::channel(()).0,
        states: Mutex::default(),
        admission_refused: AtomicBool::new(false),
        revoke_failed: AtomicBool::new(false),
        pending: AtomicUsize::new(0),
        pin_reads: AtomicUsize::new(0),
        remove_at_admit: AtomicBool::new(false),
        admitted: Mutex::default(),
        daemon_connector: Mutex::default(),
        daemon_calls: AtomicUsize::new(0),
        messaging_checks: Mutex::default(),
        slack_hold: watch::channel(false).0,
    });
    let host = Host::start(Arc::clone(&env));
    wait(|| {
        env.states
            .lock()
            .expect("reported state lock poisoned")
            .contains(&RemoteState::Online)
    })
    .await;
    let controller = Controller::new(&env.stub, kind)
        .await
        .expect("connect browser controller");
    (env, host, controller)
}
async fn wait(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("test condition was not met within ten seconds");
}
async fn ask(rpc: &RpcHandle, method: &str, params: Value) -> Result<Value, RpcError> {
    rpc.request(
        method,
        params,
        RequestTimeout::After(Duration::from_secs(5)),
    )
    .await
}
struct Events(mpsc::Sender<Value>);
impl Handler for Events {
    fn request(
        &self,
        method: String,
        _params: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
        std::future::ready(Err(RemoteError::unknown_method(&method)))
    }
    fn event(&self, name: String, payload: Value) {
        // A test that dropped its receiver no longer listens: a teardown's
        // `session.ended` is then not news. A full channel is still a bug.
        if name == "session.ended"
            && let Err(mpsc::error::TrySendError::Full(_)) = self.0.try_send(payload)
        {
            panic!("the session.ended channel is full");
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
fn canopy_version(key: &str) -> u32 {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/canopy/web-controller.json")).unwrap();
    u32::try_from(fixture[key].as_u64().unwrap()).unwrap()
}

fn web_version() -> u32 {
    canopy_version("REMOTE_PROTOCOL_VERSION")
}

fn web_floor() -> u32 {
    canopy_version("WEB_CONTROLLER_MIN_PROTOCOL_VERSION")
}

fn hello(version: u32, minimum: u32, kind: DeviceKind) -> Value {
    serde_json::json!({
        "version": {"protocolVersion": version, "appVersion": "test"},
        "controller": {"kind": kind.as_str(), "minVersion": minimum}
    })
    .into()
}

fn web_hello(kind: DeviceKind) -> Value {
    hello(web_version(), web_floor(), kind)
}
fn pair_params(proof: bool) -> Value {
    let mut values = vec![
        ("name", Value::String("Browser".to_owned())),
        ("platform", Value::String("linux".to_owned())),
        ("kind", Value::String("hosted".to_owned())),
    ];
    if proof {
        values.push(("proof", Value::String("untrusted-proof".to_owned())));
    }
    Value::object(values)
}
fn channel(name: &str) -> Value {
    Value::object([
        ("channel", Value::String(name.to_owned())),
        ("args", Value::Array(vec![])),
    ])
}
async fn pair(env: &Env, controller: &Controller) {
    assert!(
        controller
            .pair_by_code(env.identity.device_id(), "Browser", Platform::Linux)
            .await
            .expect("complete code pairing")
            .approved
    );
}
async fn control(
    env: &Env,
    controller: &Controller,
    version: u32,
) -> (RpcHandle, mpsc::Receiver<Value>) {
    let incoming = controller
        .connect_raw(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
        )
        .await
        .expect("establish pinned control session");
    let (rpc, events) = rpc_session(incoming);
    let answer = ask(
        &rpc,
        "session.hello",
        hello(version, web_floor(), controller.kind()),
    )
    .await
    .expect("negotiate control session hello");
    check_answer(&answer);
    (rpc, events)
}

fn check_answer(answer: &Value) {
    assert_eq!(
        answer.get("version").unwrap().get("protocolVersion"),
        Some(&Value::Number(f64::from(HOST_PROTOCOL_VERSION)))
    );
    for feature in [
        "controllerProfiles",
        "pairingProof",
        "hostedDelegation",
        "pairRevoke",
    ] {
        assert_eq!(
            answer.get("features").unwrap().get(feature),
            Some(&Value::Bool(true)),
            "{feature}"
        );
    }
}
async fn finish(host: HostHandle, controller: Controller) {
    host.stop().await;
    drop(controller);
}
fn error_code(result: Result<Value, RpcError>, expected: &str) {
    let Err(RpcError::Remote(error)) = result else {
        panic!("expected remote error: {result:?}");
    };
    assert_eq!(error.code.as_deref(), Some(expected));
}

#[tokio::test]
async fn code_approval_pins_relay_kind_key_and_sas() {
    let (env, host, controller) = setup().await;
    let result = controller
        .pair_by_code(env.identity.device_id(), "Browser", Platform::Linux)
        .await
        .expect("complete code pairing");
    assert!(result.approved);
    assert_eq!(result.name, "Fleet host");
    assert_eq!(result.platform, Platform::current());
    let requests = env
        .requests
        .lock()
        .expect("pairing request lock poisoned")
        .clone();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].kind, RemoteKind::Browser);
    assert_eq!(requests[0].code, result.sas);
    assert_eq!(requests[0].device_id, controller.device_id().as_str());
    assert_eq!(
        env.pins.lock().expect("pin map lock poisoned")[controller.device_id().as_str()].public_key,
        requests[0].public_key
    );
    finish(host, controller).await;
}

#[tokio::test]
async fn decline_and_expiry_return_complete_pairing_results() {
    for outcome in [
        PairingOutcome::Declined,
        PairingOutcome::Expired,
        PairingOutcome::Cancelled,
        PairingOutcome::Failed,
    ] {
        let (env, host, controller) = setup().await;
        env.outcome.send_replace(Some(outcome));
        let result = controller
            .pair_by_code(env.identity.device_id(), "Browser", Platform::Linux)
            .await
            .expect("complete code pairing");
        assert!(!result.approved);
        assert_eq!(result.name, "Fleet host");
        assert_eq!(result.platform, Platform::current());
        assert!(env.pins.lock().expect("pin map lock poisoned").is_empty());
        finish(host, controller).await;
    }
}

#[tokio::test]
async fn proof_is_refused_without_asking_and_second_request_is_refused() {
    let (env, host, controller) = setup().await;
    let incoming = controller
        .connect_raw(env.identity.device_id(), Purpose::Pair, None)
        .await
        .expect("establish pairing session");
    let (rpc, _) = rpc_session(incoming);
    ask(&rpc, "session.hello", hello(22, 19, DeviceKind::Browser))
        .await
        .expect("answer pairing session hello");
    let answer = ask(&rpc, "pair.request", pair_params(true))
        .await
        .expect("answer proof pairing request");
    assert_eq!(answer.get("approved"), Some(&Value::Bool(false)));
    assert_eq!(
        answer.get("name").and_then(Value::as_str),
        Some("Fleet host")
    );
    assert_eq!(
        answer.get("platform").and_then(Value::as_str),
        Some(Platform::current().as_str())
    );
    assert!(
        env.requests
            .lock()
            .expect("pairing request lock poisoned")
            .is_empty()
    );
    let Err(RpcError::Remote(error)) = ask(&rpc, "pair.request", pair_params(false)).await else {
        panic!("second request accepted");
    };
    assert_eq!(error.message, "This connection already asked to pair.");
    finish(host, controller).await;
}

#[tokio::test]
async fn pairing_ignores_claimed_kind_and_withdraws_on_close() {
    let (env, host, controller) = setup().await;
    env.outcome.send_replace(None);
    let incoming = controller
        .connect_raw(env.identity.device_id(), Purpose::Pair, None)
        .await
        .expect("establish pairing session");
    let sas = incoming.sas.clone();
    let (rpc, _) = rpc_session(incoming);
    let request_rpc = rpc.clone();
    let request =
        tokio::spawn(async move { ask(&request_rpc, "pair.request", pair_params(false)).await });
    wait(|| env.pending.load(Ordering::SeqCst) == 1).await;
    assert_eq!(
        env.requests.lock().expect("pairing request lock poisoned")[0].kind,
        RemoteKind::Browser
    );
    assert_eq!(
        env.requests.lock().expect("pairing request lock poisoned")[0].code,
        sas
    );
    rpc.close(CloseReason::Closed);
    wait(|| env.pending.load(Ordering::SeqCst) == 0).await;
    assert!(request.await.expect("join pairing request task").is_err());
    finish(host, controller).await;
}

#[tokio::test]
async fn unserved_kinds_are_refused_at_hello1_with_exact_text() {
    let (env, host, browser) = setup().await;
    for kind in [DeviceKind::Mobile, DeviceKind::Desktop] {
        let controller = Controller::new(&env.stub, kind)
            .await
            .expect("connect controller for kind refusal");
        for purpose in [Purpose::Pair, Purpose::Control] {
            let error = controller
                .connect_raw(env.identity.device_id(), purpose, None)
                .await
                .unwrap_err();
            assert_eq!(
                error.abort_message(),
                Some("This computer has not allowed that device.")
            );
        }
        drop(controller);
    }
    finish(host, browser).await;
}

#[tokio::test]
async fn unpaired_and_pin_key_or_kind_mismatch_are_refused_at_hello1() {
    let (env, host, controller) = setup().await;
    let error = controller
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .unwrap_err();
    assert_eq!(
        error.abort_message(),
        Some("This computer has not allowed that device.")
    );
    pair(&env, &controller).await;
    let original = env
        .pinned(controller.device_id().as_str())
        .expect("approved controller pin");
    for wrong_kind in [false, true] {
        let mut pin = original.clone();
        if wrong_kind {
            pin.kind = RemoteKind::Hosted;
        } else {
            pin.public_key = env.identity.public_key().to_base64url();
        }
        env.pins
            .lock()
            .expect("pin map lock poisoned")
            .insert(pin.device_id.clone(), pin);
        let error = controller
            .connect_raw(env.identity.device_id(), Purpose::Control, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.abort_message(),
            Some("This computer has not allowed that device.")
        );
    }
    finish(host, controller).await;
}

#[tokio::test]
async fn removal_after_authorization_is_rechecked_at_admission() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    env.remove_at_admit.store(true, Ordering::SeqCst);
    let incoming = controller
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .expect("finish handshake before admission refusal");
    let (rpc, _) = rpc_session(incoming);
    assert!(
        ask(&rpc, "session.hello", web_hello(DeviceKind::Browser))
            .await
            .is_err()
    );
    assert!(env.pin_reads.load(Ordering::SeqCst) >= 2);
    finish(host, controller).await;
}

#[cfg(unix)]
#[tokio::test]
async fn matching_version_serves_tier0_and_refuses_other_channels() {
    let (env, host, controller) = setup().await;
    let _daemon = tier0::Daemon::start(&env, tier0::fixture());
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, HOST_PROTOCOL_VERSION).await;
    // The snapshot is served, and only Tier 0 channels are.
    let shell = tier0::snapshot(&rpc, serde_json::json!({})).await;
    assert_eq!(shell["workspaces"].as_array().unwrap().len(), 1);
    error_code(
        ask(&rpc, "ipc.invoke", tier0::page_request(1)).await,
        rpc::codes::CHANNEL_UNAVAILABLE,
    );
    for name in [
        // Canopy's browser allowlist does not list the install id: every
        // served set is a strict subset of its Canopy allowlist.
        "remote-control:install-id",
        "projects:load",
        "worktrees:list",
        "chat:send",
        "settings:get",
        "terminal:write",
        "files:read",
        "desktop:session-snapshot-stale",
        "",
        "REMOTE-CONTROL:INSTALL-ID",
    ] {
        error_code(
            ask(&rpc, "ipc.invoke", channel(name)).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
    }
    for method in ["ipc.subscribe", "upload.put", "file.read"] {
        error_code(
            ask(&rpc, method, channel("desktop:session-snapshot")).await,
            rpc::codes::UNKNOWN_METHOD,
        );
    }
    finish(host, controller).await;
}

#[tokio::test]
async fn version_below_profile_floor_answers_hello_but_serves_nothing() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, web_floor() - 1).await;
    for method in ["ipc.invoke", "pair.revoke", "unknown"] {
        error_code(
            ask(&rpc, method, channel("desktop:session-snapshot-invalidate")).await,
            rpc::codes::PROTOCOL_MISMATCH,
        );
    }
    assert!(!env.pins.lock().expect("pin map lock poisoned").is_empty());
    finish(host, controller).await;
}

#[tokio::test]
async fn revoke_response_arrives_before_close() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, web_version()).await;
    assert_eq!(
        ask(&rpc, "pair.revoke", Value::object([] as [(&str, Value); 0]))
            .await
            .expect("receive successful revocation response")
            .get("revoked"),
        Some(&Value::Bool(true))
    );
    tokio::time::timeout(Duration::from_secs(5), rpc.closed())
        .await
        .expect("session must close within five seconds");
    assert!(env.pins.lock().expect("pin map lock poisoned").is_empty());
    finish(host, controller).await;
}

#[tokio::test]
async fn a_host_stop_during_a_pairing_still_sends_the_pairing_reply() {
    let (env, host, controller) = setup().await;
    // The person has not decided yet when the host starts to stop.
    env.outcome.send_replace(None);
    let host_device = env.identity.device_id().clone();
    let pairing = tokio::spawn(async move {
        let result = controller
            .pair_by_code(host_device, "Browser", Platform::Linux)
            .await;
        (controller, result)
    });
    wait(|| env.pending.load(Ordering::SeqCst) == 1).await;
    let stopping = tokio::spawn(host.stop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The person approves during the stop.
    env.outcome.send_replace(Some(PairingOutcome::Approved));
    let (controller, result) = pairing.await.unwrap();
    assert!(
        result
            .expect("the pairing reply arrives before the session ends")
            .approved,
        "the browser must see the approval the person gave"
    );
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("the host stops within its bound")
        .unwrap();
    drop(controller);
}

#[tokio::test]
async fn a_duplicate_pairing_request_during_a_host_stop_keeps_the_original_reply() {
    let (env, host, controller) = setup().await;
    env.outcome.send_replace(None);
    let incoming = controller
        .connect_raw(env.identity.device_id(), Purpose::Pair, None)
        .await
        .unwrap();
    let (rpc, _) = rpc_session(incoming);
    let original = rpc.clone();
    let first =
        tokio::spawn(async move { ask(&original, "pair.request", pair_params(false)).await });
    wait(|| env.pending.load(Ordering::SeqCst) == 1).await;
    let stopping = tokio::spawn(host.stop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    // A duplicate request during the stop is refused, and must not end the
    // session before the original reply.
    assert!(ask(&rpc, "pair.request", pair_params(false)).await.is_err());
    env.outcome.send_replace(Some(PairingOutcome::Approved));
    let reply = first
        .await
        .unwrap()
        .expect("the original pairing reply arrives after a duplicate");
    assert_eq!(reply.get("approved"), Some(&Value::Bool(true)));
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("the host stops within its bound")
        .unwrap();
    drop(controller);
}

#[tokio::test]
async fn a_refusal_during_a_revoke_does_not_lose_the_revoke_reply() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    let (rpc, _events) = control(&env, &controller, web_version()).await;
    env.revoke_hold.send_replace(true);
    let revoking = rpc.clone();
    let revoke = tokio::spawn(async move {
        ask(
            &revoking,
            "pair.revoke",
            Value::object([] as [(&str, Value); 0]),
        )
        .await
    });
    // The daemon has removed the pin and is still saving the removal.
    wait(|| env.pins.lock().unwrap().is_empty()).await;
    error_code(
        ask(&rpc, "session.hello", web_hello(DeviceKind::Browser)).await,
        rpc::codes::CONTROLLER_REFUSED,
    );
    env.revoke_hold.send_replace(false);
    assert_eq!(
        revoke
            .await
            .unwrap()
            .expect("the revoke reply arrives after the refusal")
            .get("revoked"),
        Some(&Value::Bool(true))
    );
    tokio::time::timeout(Duration::from_secs(5), rpc.closed())
        .await
        .unwrap();
    finish(host, controller).await;
}

#[tokio::test]
async fn failed_revoke_keeps_device_refused() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    env.revoke_failed.store(true, Ordering::SeqCst);
    let (rpc, _) = control(&env, &controller, web_version()).await;
    error_code(
        ask(&rpc, "pair.revoke", Value::object([] as [(&str, Value); 0])).await,
        "remote_revoke_failed",
    );
    error_code(
        ask(
            &rpc,
            "ipc.invoke",
            channel("desktop:session-snapshot-invalidate"),
        )
        .await,
        rpc::codes::CONTROLLER_REFUSED,
    );
    assert!(
        controller
            .connect_raw(env.identity.device_id(), Purpose::Control, None)
            .await
            .is_err()
    );
    finish(host, controller).await;
}

#[tokio::test]
async fn lease_revocation_and_host_stop_send_ended_before_close() {
    for reason in [
        Some(LeaseEnd::Revoked),
        Some(LeaseEnd::Disconnected),
        Some(LeaseEnd::Disabled),
        None,
    ] {
        let (env, host, controller) = setup().await;
        pair(&env, &controller).await;
        let (rpc, mut events) = control(&env, &controller, web_version()).await;
        if let Some(reason) = reason {
            env.end.send_replace(Some(reason));
            tokio::time::timeout(Duration::from_secs(5), rpc.closed())
                .await
                .expect("lease termination must close session within five seconds");
            host.stop().await;
        } else {
            struct ResetHold;
            impl Drop for ResetHold {
                fn drop(&mut self) {
                    fleet_relay::testing::HOLD_UNTIL_DRAIN.with(|hold| hold.send_replace(false));
                }
            }
            let _reset = ResetHold;
            fleet_relay::testing::HOLD_UNTIL_DRAIN.with(|hold| hold.send_replace(true));
            host.stop().await;
        }
        tokio::time::timeout(Duration::from_secs(5), rpc.closed())
            .await
            .expect("session must close within five seconds");
        let event = events.try_recv().expect("session.ended must precede close");
        assert_eq!(
            event.get("reason").and_then(Value::as_str),
            Some(if reason == Some(LeaseEnd::Revoked) {
                "revoked"
            } else {
                "disconnected"
            })
        );
        drop(controller);
    }
}

fn now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

async fn delegated_incoming(
    env: &Env,
    root: &Controller,
    child: &Controller,
    expiry: u64,
) -> IncomingSession {
    let claim = root.delegate(*child.public_key(), expiry);
    child
        .connect_raw_with_delegation(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
            serde_json::to_value(claim).unwrap(),
        )
        .await
        .expect("delegated handshake")
}

async fn delegated_control(
    env: &Env,
    root: &Controller,
    child: &Controller,
    expiry: u64,
) -> (RpcHandle, mpsc::Receiver<Value>) {
    let incoming = delegated_incoming(env, root, child, expiry).await;
    let (rpc, events) = rpc_session(incoming);
    let answer = ask(&rpc, "session.hello", web_hello(child.kind()))
        .await
        .expect("delegated hello");
    check_answer(&answer);
    (rpc, events)
}

#[tokio::test]
async fn hosted_code_pairing_pins_hosted_and_root_has_only_install_id() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    assert_eq!(
        env.pinned(root.device_id().as_str()).unwrap().kind,
        RemoteKind::Hosted
    );
    let (rpc, _) = control(&env, &root, web_version()).await;
    #[cfg(unix)]
    error_code(
        ask(&rpc, "ipc.invoke", tier0::page_request(1)).await,
        rpc::codes::CHANNEL_UNAVAILABLE,
    );
    assert_eq!(
        ask(&rpc, "ipc.invoke", channel("remote-control:install-id"))
            .await
            .unwrap()
            .get("installId")
            .and_then(Value::as_str),
        Some("stable-test-install")
    );
    for method in ["ipc.invoke", "ipc.subscribe", "ipc.unsubscribe", "unknown"] {
        error_code(
            ask(&rpc, method, channel("desktop:session-snapshot")).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
    }
    finish(host, root).await;
}

#[tokio::test]
async fn lost_pair_reply_requires_fresh_approval() -> Result<(), Box<dyn std::error::Error>> {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let device = env.identity.device_id();
    let incoming = root
        .connect_raw(device.clone(), Purpose::Pair, None)
        .await?;
    let (rpc, _) = rpc_session(incoming);
    env.outcome.send_replace(None);
    tokio::select! {
        () = wait(|| env.pending.load(Ordering::SeqCst) == 1) => {}
        _ = ask(&rpc, "pair.request", pair_params(false)) => panic!("pair answered before approval"),
    }
    env.outcome.send_replace(Some(PairingOutcome::Approved));
    wait(|| env.pinned(root.device_id().as_str()).is_some()).await;
    let original = env
        .pinned(root.device_id().as_str())
        .ok_or("missing original pin")?;
    rpc.close(CloseReason::Closed);

    env.outcome.send_replace(Some(PairingOutcome::Declined));
    let retry = root
        .pair_by_code(device.clone(), "Browser", Platform::Linux)
        .await?;
    let requests = env
        .requests
        .lock()
        .map_err(|_| "pairing lock poisoned")?
        .len();
    assert!(
        requests == 2 && !retry.approved,
        "the next connection must ask again and honor the refusal"
    );
    assert_eq!(
        env.pinned(root.device_id().as_str()),
        Some(original),
        "a declined retry must keep the original pin"
    );

    env.outcome.send_replace(Some(PairingOutcome::Approved));
    let paired = root.pair_by_code(device, "Retry", Platform::Linux).await?;
    let pin = env.pinned(root.device_id().as_str());
    assert!(
        paired.approved && pin.is_some_and(|pin| pin.name == "Retry"),
        "the new approval must replace the earlier pin"
    );
    let (current, _) = control(&env, &root, web_version()).await;
    let reply = ask(&current, "pair.revoke", serde_json::json!({}).into()).await;
    assert!(
        matches!(reply, Ok(value) if value.get("revoked") == Some(&Value::Bool(true))),
        "a current lease must accept revoke without parameters"
    );
    assert!(
        env.pinned_by_key(&root.public_key().to_base64url())
            .is_none(),
        "one revoke must remove all access for this root"
    );
    finish(host, root).await;
    Ok(())
}

#[tokio::test]
async fn hosted_proof_is_ignored_and_the_person_is_asked() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let incoming = root
        .connect_raw(env.identity.device_id(), Purpose::Pair, None)
        .await
        .unwrap();
    let (rpc, _) = rpc_session(incoming);
    // Hosted pairing is by code only: the proof is ignored, the person decides.
    let result = ask(&rpc, "pair.request", pair_params(true)).await.unwrap();
    assert_eq!(result.get("approved"), Some(&Value::Bool(true)));
    assert!(result.get("name").is_some());
    assert!(result.get("platform").is_some());
    let requests = env.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].kind, RemoteKind::Hosted);
    finish(host, root).await;
}

#[tokio::test]
async fn malformed_delegations_never_fall_back_to_a_pinned_controller() {
    for kind in [DeviceKind::Browser, DeviceKind::Hosted] {
        let (env, host, controller) = setup_kind(kind).await;
        pair(&env, &controller).await;
        let count = env.requests.lock().unwrap().len();
        for purpose in [Purpose::Control, Purpose::Pair] {
            for claim in [serde_json::Value::Null, serde_json::json!({})] {
                let error = controller
                    .connect_raw_with_delegation(env.identity.device_id(), purpose, None, claim)
                    .await
                    .unwrap_err();
                assert_eq!(
                    error.abort_message(),
                    Some("This computer has not allowed that device.")
                );
                assert_eq!(env.pending.load(Ordering::SeqCst), 0);
                assert_eq!(env.requests.lock().unwrap().len(), count);
            }
        }
        finish(host, controller).await;
    }
}

#[tokio::test]
async fn a_v1_signature_cannot_authorize_a_first_party_client() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let mut claim =
        serde_json::to_value(root.delegate(*child.public_key(), now_ms() + 60_000)).unwrap();
    claim["firstPartyClient"] = serde_json::json!("slack");
    let result = child
        .connect_raw_with_delegation(env.identity.device_id(), Purpose::Control, None, claim)
        .await;
    let error = result.expect_err("signature does not bind the client");
    assert_eq!(
        error.abort_message(),
        Some("This computer has not allowed that device.")
    );
    finish(host, root).await;
}

#[tokio::test]
async fn first_party_sessions_scope_messaging_calls() {
    use serde_json::json;
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let limit = "🦀".repeat(256);
    let too_long = format!("{limit}x");
    let mut refused = Vec::new();
    for (name, subject) in [
        ("slack", Some("Slack mentions")),
        ("telegram", Some("Telegram messages")),
        ("discord", Some("Discord messages")),
        ("webhook", Some("webhook messages")),
        ("webhook-workflow", None),
        ("linear", None),
        ("bot-triggers", None),
    ] {
        let client = serde_json::from_value(json!(name)).unwrap();
        let claim = root.delegate_for(*child.public_key(), now_ms() + 60_000, Some(client));
        let wire = serde_json::to_value(claim).unwrap();
        assert_eq!(wire["firstPartyClient"], name);
        let incoming = child
            .connect_raw_with_delegation(env.identity.device_id(), Purpose::Control, None, wire)
            .await
            .unwrap();
        let (rpc, _) = rpc_session(incoming);
        check_answer(
            &ask(&rpc, "session.hello", web_hello(child.kind()))
                .await
                .unwrap(),
        );
        for alias in [
            "app-advisor:slack-turn-status",
            "app-advisor:messaging-turn-status",
        ] {
            let request = |fields| json!({"channel":alias,"args":[fields]});
            let status = json!({"chatId":"c","userMessageId":"m"});
            let result = ask(&rpc, "ipc.invoke", request(status.clone()).into()).await;
            if name != "slack" {
                assert!(result.is_err(), "Status client {name}");
                error_code(result, rpc::codes::CHANNEL_UNAVAILABLE);
                continue;
            }
            let reply = result.unwrap();
            assert_eq!(reply.to_json(), json!({"state":"not_found"}));
            for fields in [
                json!({"chatId":"c","userMessageId":"m","extra":true}),
                json!({"chatId":too_long,"userMessageId":"m"}),
                json!({"chatId":"c","userMessageId":too_long}),
                json!({"chatId":"","userMessageId":"m"}),
                json!({"chatId":"c","userMessageId":""}),
                json!({"wrongKey":"c","userMessageId":"m"}),
                json!({"chatId":"c","wrongKey":"m"}),
            ] {
                let result = ask(&rpc, "ipc.invoke", request(fields).into()).await;
                error_code(result, rpc::codes::CHANNEL_UNAVAILABLE);
            }
            for key in ["chatId", "userMessageId"] {
                let mut fields = status.clone();
                fields[key] = json!(limit);
                match ask(&rpc, "ipc.invoke", request(fields).into()).await {
                    Ok(reply) => assert_eq!(reply.to_json(), json!({"state":"not_found"})),
                    Err(error) => {
                        error_code(Err(error), rpc::codes::CHANNEL_UNAVAILABLE);
                        refused.push(format!(
                            "Status read refused {key} at 1024 bytes on {alias}"
                        ));
                    }
                }
            }
        }
        let command_id = "é".repeat(256);
        let mut command = json!({"channel":"chat:command", "args":[{
            "schemaVersion":1, "commandId":command_id, "projectId":"app-advisor",
            "worktreeId":format!("{name}-conversations"),
            "command":{"type":"chat.send_message", "chatId":"c", "userMessageId":"m", "text":"hi"}
        }]});
        let result = ask(&rpc, "ipc.invoke", command.clone().into()).await;
        if let Some(subject) = subject {
            assert_eq!(
                result.unwrap().to_json(),
                json!({
                    "commandId": command_id, "revision": 0, "outcome": "rejected",
                    "reason": format!("This computer isn't listening for {subject} yet.")
                })
            );
        } else {
            error_code(result, rpc::codes::CHANNEL_UNAVAILABLE);
        }
        let other = if name == "slack" { "telegram" } else { "slack" };
        for (field, value) in [
            ("commandId", json!("x".repeat(257))),
            ("commandId", json!("")),
            ("schemaVersion", json!(2)),
            ("projectId", json!("other")),
            ("worktreeId", json!(format!("{other}-conversations"))),
            ("command", json!({"type":"chat.create"})),
        ] {
            let mut invalid = command.clone();
            invalid["args"][0][field] = value;
            let result = ask(&rpc, "ipc.invoke", invalid.into()).await;
            error_code(result, rpc::codes::CHANNEL_UNAVAILABLE);
        }
        let request = command["args"][0].as_object_mut().unwrap();
        request.remove("worktreeId");
        for params in [
            command.into(),
            channel("remote-control:install-id"),
            channel("desktop:session-snapshot"),
            channel("desktop:session-snapshot-invalidate"),
            channel("app-advisor:messaging-turn-status"),
            channel("app-advisor:slack-turn-status"),
            channel("app-advisor:slack-relevance"),
            channel("chat:command"),
            json!({"channel":"chat:command", "args":[{"commandId":1}]}).into(),
            json!({"channel":"chat:command", "args":[{"commandId":"id"}, {}]}).into(),
            #[cfg(unix)]
            tier0::page_request(1),
        ] {
            error_code(
                ask(&rpc, "ipc.invoke", params).await,
                rpc::codes::CHANNEL_UNAVAILABLE,
            );
        }
        error_code(
            ask(&rpc, "pair.revoke", json!({}).into()).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
        rpc.close(CloseReason::Closed);
    }
    assert_eq!(
        *env.messaging_checks.lock().expect("messaging checks lock"),
        [
            (MessagingChannel::Slack, true),
            (MessagingChannel::Telegram, false),
            (MessagingChannel::Discord, false),
        ]
    );
    assert_eq!(env.daemon_calls.load(Ordering::SeqCst), 0);
    finish(host, root).await;
    assert!(refused.is_empty(), "\n{}", refused.join("\n"));
}

#[tokio::test]
async fn delegated_admission_refuses_each_invalid_authority() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let original = env.pinned(root.device_id().as_str()).unwrap();
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let browser = Controller::new(&env.stub, DeviceKind::Browser)
        .await
        .unwrap();
    let stranger = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let now = now_ms();
    let valid = root.delegate(*child.public_key(), now + 60_000);
    let mut bad_signature = valid;
    bad_signature.signature[0] ^= 1;
    let cases = [
        (
            "wrong kind",
            &browser,
            Purpose::Control,
            root.delegate(*browser.public_key(), now + 60_000),
        ),
        (
            "session_key_mismatch",
            &child,
            Purpose::Control,
            root.delegate(*root.public_key(), now + 60_000),
        ),
        (
            "expired",
            &child,
            Purpose::Control,
            root.delegate(*child.public_key(), now - 1),
        ),
        (
            "expiry_too_far",
            &child,
            Purpose::Control,
            root.delegate(*child.public_key(), now + 660_000),
        ),
        ("bad_signature", &child, Purpose::Control, bad_signature),
        (
            "root_not_trusted",
            &child,
            Purpose::Control,
            stranger.delegate(*child.public_key(), now + 60_000),
        ),
        ("pair purpose", &child, Purpose::Pair, valid),
    ];
    for (case, controller, purpose, claim) in cases {
        let error = controller
            .connect_raw_with_delegation(
                env.identity.device_id(),
                purpose,
                None,
                serde_json::to_value(claim).unwrap(),
            )
            .await
            .expect_err(case);
        assert_eq!(
            error.abort_message(),
            Some("This computer has not allowed that device."),
            "{case}"
        );
    }
    let mut browser_pin = original.clone();
    browser_pin.kind = RemoteKind::Browser;
    env.pins
        .lock()
        .unwrap()
        .insert(original.device_id.clone(), browser_pin);
    let error = child
        .connect_raw_with_delegation(
            env.identity.device_id(),
            Purpose::Control,
            None,
            serde_json::to_value(valid).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.abort_message(),
        Some("This computer has not allowed that device.")
    );
    env.pins.lock().unwrap().remove(&original.device_id);
    let error = child
        .connect_raw_with_delegation(
            env.identity.device_id(),
            Purpose::Control,
            None,
            serde_json::to_value(valid).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.abort_message(),
        Some("This computer has not allowed that device.")
    );
    env.pins
        .lock()
        .unwrap()
        .insert(original.device_id.clone(), original);
    env.remove_at_admit.store(true, Ordering::SeqCst);
    let incoming = child
        .connect_raw_with_delegation(
            env.identity.device_id(),
            Purpose::Control,
            None,
            serde_json::to_value(valid).unwrap(),
        )
        .await
        .unwrap();
    let (rpc, _) = rpc_session(incoming);
    assert!(
        ask(&rpc, "session.hello", web_hello(DeviceKind::Hosted))
            .await
            .is_err()
    );
    finish(host, root).await;
}

#[tokio::test]
async fn delegation_expiry_sends_disconnected_before_close() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, mut events) = delegated_control(&env, &root, &child, now_ms() + 2000).await;
    assert_eq!(
        env.admitted.lock().unwrap()[0].device,
        root.device_id().as_str()
    );
    assert_eq!(
        ask(&rpc, "ipc.invoke", channel("remote-control:install-id"))
            .await
            .unwrap()
            .get("installId")
            .and_then(Value::as_str),
        Some("stable-test-install")
    );
    tokio::time::timeout(Duration::from_secs(5), rpc.closed())
        .await
        .unwrap();
    let event = events.try_recv().expect("ended before close");
    assert_eq!(
        event.get("reason").and_then(Value::as_str),
        Some("disconnected")
    );
    finish(host, root).await;
}

#[tokio::test]
async fn removal_refuses_the_next_request_before_the_lease_end_notification() {
    for delegated in [false, true] {
        let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
        pair(&env, &root).await;
        let child = Controller::new(&env.stub, DeviceKind::Hosted)
            .await
            .unwrap();
        let (rpc, mut events) = if delegated {
            delegated_control(&env, &root, &child, now_ms() + 60_000).await
        } else {
            control(&env, &root, web_version()).await
        };
        // Keep both lease notifications pending while removing the root pin.
        env.pins.lock().unwrap().remove(root.device_id().as_str());
        error_code(
            ask(&rpc, "ipc.invoke", channel("remote-control:install-id")).await,
            rpc::codes::CONTROLLER_REFUSED,
        );
        tokio::time::timeout(Duration::from_secs(5), rpc.closed())
            .await
            .unwrap();
        // The refusal ends the session itself: session.ended precedes the close.
        let event = events.try_recv().expect("session.ended before close");
        assert_eq!(
            event.get("reason").and_then(Value::as_str),
            Some("revoked"),
            "delegated: {delegated}"
        );
        finish(host, root).await;
    }
}

#[tokio::test]
async fn an_ended_lease_refuses_the_next_request_before_its_notification() {
    for (end, reason) in [
        (LeaseEnd::Disabled, "disconnected"),
        (LeaseEnd::Disconnected, "disconnected"),
        (LeaseEnd::Revoked, "revoked"),
    ] {
        let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
        pair(&env, &root).await;
        let (rpc, mut events) = control(&env, &root, web_version()).await;
        env.quiet_end.send_replace(Some(end));
        error_code(
            ask(&rpc, "ipc.invoke", channel("remote-control:install-id")).await,
            rpc::codes::CONTROLLER_REFUSED,
        );
        tokio::time::timeout(Duration::from_secs(5), rpc.closed())
            .await
            .unwrap();
        let event = events.try_recv().expect("session.ended before close");
        assert_eq!(
            event.get("reason").and_then(Value::as_str),
            Some(reason),
            "{end:?}"
        );
        finish(host, root).await;
    }
}

#[tokio::test]
async fn pending_slack_calls_leave_controller_answers_free() {
    use fleet_relay::delegation::FirstPartyClient::Slack;
    use serde_json::json;
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let (controller, _) = control(&env, &root, web_version()).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let claim = root.delegate_for(*child.public_key(), now_ms() + 60_000, Some(Slack));
    let peer = env.identity.device_id();
    let incoming = child
        .connect_raw_with_delegation(peer, Purpose::Control, None, json!(claim))
        .await
        .unwrap();
    let (rpc, _) = rpc_session(incoming);
    let hello = ask(&rpc, "session.hello", web_hello(child.kind()));
    hello.await.unwrap();
    env.slack_hold.send_replace(true);
    let mut waiting = Vec::new();
    for index in 0..4 {
        let rpc = rpc.clone();
        let command = json!({"channel":"chat:command","args":[{"schemaVersion":1,
            "commandId":index.to_string(),"projectId":"app-advisor","worktreeId":"slack-conversations",
            "command":{"type":"chat.send_message","chatId":"thread","userMessageId":"m","text":"hi"}}]});
        waiting.push(tokio::spawn(async move {
            rpc.request("ipc.invoke", command.into(), RequestTimeout::Never)
                .await
        }));
    }
    wait(|| env.pending.load(Ordering::SeqCst) == 4).await;
    let request = channel("remote-control:install-id");
    let answer = ask(&controller, "ipc.invoke", request).await;
    env.slack_hold.send_replace(false);
    for task in waiting {
        task.await.unwrap().unwrap();
    }
    let reply = answer.expect("Slack blocked controller");
    let install = reply.get("installId").and_then(Value::as_str);
    assert_eq!(install, Some("stable-test-install"));
    finish(host, root).await;
}

#[tokio::test]
async fn pending_code_pairings_do_not_hold_the_answer_slots() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    // Every later code request waits for the person.
    env.outcome.send_replace(None);
    // Twice the host's answer slots (4).
    let mut waiting = Vec::new();
    for _ in 0..8 {
        let other = Controller::new(&env.stub, DeviceKind::Browser)
            .await
            .unwrap();
        let host_device = env.identity.device_id().clone();
        waiting.push(tokio::spawn(async move {
            let result = other
                .pair_by_code(host_device, "Browser", Platform::Linux)
                .await;
            (other, result)
        }));
    }
    // Enough waiting requests to hold every answer slot if they took one.
    wait(|| env.pending.load(Ordering::SeqCst) >= 4).await;
    // A paired controller still gets its answers while the person decides.
    let (rpc, _events) = tokio::time::timeout(
        Duration::from_secs(5),
        control(&env, &controller, web_version()),
    )
    .await
    .expect("pending pairings blocked another controller's answers");
    drop(rpc);
    env.outcome.send_replace(Some(PairingOutcome::Declined));
    for task in waiting {
        let (_other, result) = task.await.unwrap();
        assert!(!result.expect("pairing answers after the decision").approved);
    }
    finish(host, controller).await;
}

#[tokio::test]
async fn lost_revoke_reply_leaves_no_access() -> Result<(), Box<dyn std::error::Error>> {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted).await?;
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    env.revoke_hold.send_replace(true);
    let mut done = env.revoke_done.subscribe();
    let revoke = ask(&rpc, "pair.revoke", serde_json::json!({}).into());
    tokio::pin!(revoke);
    tokio::select! {
        () = wait(|| env.revoke_hold.receiver_count() != 0) => {}
        _ = &mut revoke => panic!("early revoke reply"),
    }
    let read = ask(&rpc, "ipc.invoke", channel("remote-control:install-id")).await;
    assert!(
        matches!(read, Err(RpcError::Remote(error))
            if error.code.as_deref() == Some(rpc::codes::CONTROLLER_REFUSED)),
        "the old lease must not read the install ID"
    );
    rpc.close(CloseReason::Closed);
    assert!(
        matches!(revoke.await, Err(RpcError::Closed(CloseReason::Closed))),
        "the controller must close without a revoke reply"
    );
    env.revoke_hold.send_replace(false);
    tokio::time::timeout(Duration::from_secs(5), done.changed()).await??;
    assert!(
        env.pinned(root.device_id().as_str()).is_none(),
        "a lost reply must not restore the pin"
    );

    let next = Controller::new(&env.stub, DeviceKind::Hosted).await?;
    let claim = root.delegate(*next.public_key(), now_ms() + 60_000);
    let reconnect = next
        .connect_raw_with_delegation(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
            serde_json::to_value(claim)?,
        )
        .await;
    assert!(
        matches!(reconnect, Err(ConnectError::PeerAborted(reason))
            if reason == "This computer has not allowed that device."),
        "a new connection must get an admission refusal, not a removal result"
    );
    finish(host, root).await;
    Ok(())
}

#[tokio::test]
async fn delegated_revoke_removes_root_and_ends_root_and_children() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let sibling = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (root_rpc, mut root_events) = control(&env, &root, web_version()).await;
    let (sibling_rpc, mut sibling_events) =
        delegated_control(&env, &root, &sibling, now_ms() + 60_000).await;
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    let result = ask(&rpc, "pair.revoke", Value::object([] as [(&str, Value); 0]))
        .await
        .unwrap();
    assert_eq!(result.get("revoked"), Some(&Value::Bool(true)));
    tokio::time::timeout(Duration::from_secs(5), rpc.closed())
        .await
        .unwrap();
    for (other, events) in [
        (root_rpc, &mut root_events),
        (sibling_rpc, &mut sibling_events),
    ] {
        tokio::time::timeout(Duration::from_secs(5), other.closed())
            .await
            .unwrap();
        assert_eq!(
            events
                .try_recv()
                .unwrap()
                .get("reason")
                .and_then(Value::as_str),
            Some("revoked")
        );
    }
    assert!(env.pinned(root.device_id().as_str()).is_none());
    assert_eq!(
        env.admitted
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.device == root.device_id().as_str())
            .count(),
        3
    );
    finish(host, root).await;
}

#[cfg(unix)]
#[tokio::test]
async fn production_version_22_negotiates_with_all_security_features() {
    let (env, host, controller) = setup().await;
    let _daemon = tier0::Daemon::start(&env, tier0::fixture());
    pair(&env, &controller).await;
    let incoming = controller
        .connect_raw(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
        )
        .await
        .unwrap();
    let (rpc, _events) = rpc_session(incoming);
    let answer = ask(&rpc, "session.hello", hello(22, 19, DeviceKind::Browser))
        .await
        .unwrap();
    check_answer(&answer);
    let shell = tier0::snapshot(&rpc, serde_json::json!({})).await;
    assert_eq!(shell["worktrees"].as_array().unwrap().len(), 1);
    // A controller floor above the host's version gets the hello, nothing more.
    let incoming = controller
        .connect_raw(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
        )
        .await
        .unwrap();
    let (rpc, _events) = rpc_session(incoming);
    let floor = hello(web_version(), web_floor() + 1, DeviceKind::Browser);
    assert!(ask(&rpc, "session.hello", floor).await.is_ok());
    for method in ["ipc.invoke", "pair.revoke"] {
        error_code(
            ask(&rpc, method, channel("desktop:session-snapshot")).await,
            rpc::codes::PROTOCOL_MISMATCH,
        );
    }
    finish(host, controller).await;
}

#[cfg(unix)]
#[path = "tier0.rs"]
mod tier0;
