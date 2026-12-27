//! Durable Remote Control state and its authorization fence.
#![expect(
    clippy::expect_used,
    reason = "security contract helpers panic with context on setup failures"
)]
use crate::test_tempdir as tempfile;

use fleet_core::remote::{
    MessagingChange, MessagingChannel, MessagingMode, RemoteMessaging, RemoteState,
};
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths, ctx::RequestCtx};
use fleet_proc::Supervisor;
use fleet_protocol::{RequestBody, ResponseBody};

use data_encoding::BASE64URL_NOPAD;
use fleet_canopy::Origin;
use fleet_core::{
    Change, WorktreeId,
    canopy::CanopySignInResult,
    remote::{
        AdmitRefusal, LeaseEnd, MintFailure, PairingOutcome, PairingRequest, RemoteErrorReason,
        RemoteKind,
    },
};
use fleet_daemon::{
    bus::{BusConfig, Delivery, EventBus},
    canopy::{CanopyService, remote::RemoteService},
    catalog_events::CatalogEvents,
    secrets::{
        sealed::{KeyStore, MemoryKeyStore, SealedVault, SlotKey},
        vault::{FileVault, Vault},
    },
};
use fleet_protocol::{
    error::ErrorCode,
    event::{Epoch, EventBody, SubscriptionFilter},
};
use fleet_relay::Identity;
use fleet_store::{Store, StoreConfig};
use futures::FutureExt as _;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU16, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn messaging_defaults_have_no_targets() {
    use MessagingChannel::{Discord, Slack, Telegram};

    let rig = Rig::new(Origin::production()).await;
    let settings = rig.remote.get_remote_messaging();
    assert!(settings.master);
    for channel in [Slack, Telegram, Discord] {
        let target = &settings.channels[channel.as_str()];
        assert!(!target.enabled);
        assert_eq!(target.worktree, None);
        assert_eq!(target.model, None);
    }
    rig.canopy.shutdown().await;
}

#[test]
fn messaging_needs_master_channel_and_worktree() {
    let mut settings = RemoteMessaging::default();
    let channel = MessagingChannel::Telegram;
    settings.channels.get_mut("telegram").unwrap().enabled = true;
    assert!(!settings.active(channel));
    settings.channels.get_mut("telegram").unwrap().worktree = Some(WorktreeId::new());
    assert!(settings.active(channel));
    settings.master = false;
    assert!(!settings.active(channel));
}

#[test]
fn messaging_master_leaves_channels_off() {
    let mut settings = RemoteMessaging::default();
    let channel = MessagingChannel::Discord;
    settings.channels.get_mut("discord").unwrap().worktree = Some(WorktreeId::new());
    for enabled in [false, true] {
        settings.apply(MessagingChange::Master { enabled });
        assert_eq!(settings.master, enabled);
        assert!(!settings.active(channel));
        assert!(!settings.channels["discord"].enabled);
    }
}

async fn messaging_kernel(paths: &Paths, canopy_origin: Origin) -> Arc<fleet_daemon::Kernel> {
    fleet_daemon::test_support::open(
        paths.clone(),
        DaemonConfig {
            canopy_origin,
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::new(),
    )
    .await
    .expect("open messaging test kernel")
}

fn messaging_events(kernel: &fleet_daemon::Kernel) -> fleet_daemon::bus::Subscription {
    kernel
        .bus()
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .expect("subscribe to catalog changes")
}

async fn messaging(paths: &Paths, canopy_origin: Origin, body: RequestBody) -> RemoteMessaging {
    let kernel = messaging_kernel(paths, canopy_origin).await;
    call_messaging(kernel, body).await
}

async fn signed(paths: &Paths, provider: &Provider, body: RequestBody) -> RemoteMessaging {
    let kernel = messaging_kernel(paths, provider.origin.clone()).await;
    sign_in(&kernel.deps.canopy).await;
    call_messaging(kernel, body).await
}

async fn call_messaging(kernel: Arc<fleet_daemon::Kernel>, body: RequestBody) -> RemoteMessaging {
    let mut events = messaging_events(&kernel);
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    let write = matches!(body, RequestBody::SetRemoteMessaging(_));
    let reply = kernel
        .handle(&ctx, body)
        .await
        .expect("call messaging method");
    let ResponseBody::RemoteMessaging(settings) = reply else {
        panic!("expected messaging settings")
    };
    if write {
        kernel.deps.catalogs.flush_now();
        next_remote_notice(&mut events, "messaging settings").await;
    }
    kernel.shutdown().await;
    settings
}

pub(crate) fn slack_mode(mode: &str) -> RequestBody {
    let change = json!({"scope":"permission_mode", "channel":"slack", "permission_mode":mode});
    let request = serde_json::from_value(change).expect("Slack permission change");
    RequestBody::SetRemoteMessaging(request)
}

#[tokio::test]
async fn messaging_permission_is_local_to_one_service_and_origin() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let other = Origin::parse("http://127.0.0.1:8102").unwrap();
    let get = RequestBody::GetRemoteMessaging;
    let original = signed(&paths, &provider, get.clone()).await;
    let mut expected = json!(original);
    expected["channels"]["slack"]["permission_mode"] = json!("full_access");
    let saved = signed(&paths, &provider, slack_mode("full_access")).await;
    assert_eq!(json!(saved), expected);
    assert_eq!(messaging(&paths, other, get.clone()).await, original);
    assert_eq!(signed(&paths, &provider, get).await, saved);
}

#[tokio::test]
async fn slack_raise_and_settings_commit_together() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let kernel = messaging_kernel(&paths, provider.origin.clone()).await;
    sign_in(&kernel.deps.canopy).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    let initial = kernel.remote_control().get_remote_messaging();
    rusqlite::Connection::open(&paths.db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER watch_raise BEFORE INSERT ON kv WHEN NEW.key = 'remote.slack-raised'
         BEGIN SELECT RAISE(ABORT, 'keep the current level'); END;",
        )
        .unwrap();
    assert!(
        kernel
            .handle(&ctx, slack_mode("accept_edits"))
            .await
            .is_err()
    );
    assert_eq!(kernel.remote_control().get_remote_messaging(), initial);
    kernel.shutdown().await;
    assert_eq!(
        signed(&paths, &provider, RequestBody::GetRemoteMessaging).await,
        initial
    );
}

#[tokio::test]
async fn slack_off_reports_the_active_level() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let kernel = messaging_kernel(&paths, provider.origin.clone()).await;
    sign_in(&kernel.deps.canopy).await;
    let remote = kernel.remote_control();
    remote.set_remote_control(Some(true), None).await.unwrap();
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    let channel = slack(Some(true), Change::Set(WorktreeId::new()), Change::Keep);
    kernel.handle(&ctx, channel).await.unwrap();
    kernel
        .handle(&ctx, slack_mode("accept_edits"))
        .await
        .unwrap();
    let saved = remote.get_remote_messaging();
    refuse_messaging_writes(&paths).unwrap();
    let master = RequestBody::SetRemoteMessaging(MessagingChange::Master { enabled: false });
    let channel = slack(Some(false), Change::Keep, Change::Keep);
    let active =
        "Fleet could not save the off setting. The raised Slack permission level is still active.";
    let ordinary = "Remote Control state could not be saved";
    for (request, message) in [
        (master.clone(), active),
        (channel, active),
        (slack_mode("ask"), ordinary),
    ] {
        let error = kernel.handle(&ctx, request).await.unwrap_err();
        assert_eq!(error.message, message);
        assert_eq!(remote.get_remote_messaging(), saved);
    }
    remote.set_remote_control(Some(false), None).await.unwrap();
    assert_eq!(
        kernel.handle(&ctx, master).await.unwrap_err().message,
        ordinary
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn messaging_permission_survives_a_failed_save() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let saved = signed(&paths, &provider, slack_mode("accept_edits")).await;
    let kernel = messaging_kernel(&paths, provider.origin.clone()).await;
    sign_in(&kernel.deps.canopy).await;
    refuse_messaging_writes(&paths).unwrap();
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    for mode in ["full_access", "ask"] {
        assert!(kernel.handle(&ctx, slack_mode(mode)).await.is_err());
        assert_eq!(kernel.remote_control().get_remote_messaging(), saved);
        provider.second_account.store(true, Ordering::SeqCst);
        sign_in(&kernel.deps.canopy).await;
        let remote = kernel.remote_control();
        assert_ne!(remote.get_remote_messaging(), saved);
        let gate = remote.hold_remote_commit().await;
        let mut change = Box::pin(kernel.handle(&ctx, slack_mode(mode)));
        assert!(futures::poll!(&mut change).is_pending());
        provider.second_account.store(false, Ordering::SeqCst);
        sign_in(&kernel.deps.canopy).await;
        drop(gate);
        let code = change.await.err().map(|error| error.code);
        assert_eq!(code, Some(ErrorCode::Conflict), "Account change: {mode}");
        assert_eq!(remote.get_remote_messaging(), saved);
    }
    kernel.shutdown().await;
    drop(kernel);
    let get = RequestBody::GetRemoteMessaging;
    assert_eq!(signed(&paths, &provider, get).await, saved);
}

#[tokio::test]
async fn messaging_permission_announces_when_auth_changes_effective_mode_with_remote_off() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let kernel = messaging_kernel(&paths, provider.origin.clone()).await;
    let remote = kernel.remote_control();
    assert!(!remote.get_remote_control().enabled);
    assert_eq!(remote.get_remote_control().state, RemoteState::Off);

    let mut events = messaging_events(&kernel);
    let assert_no_remote_notice = |events: &mut fleet_daemon::bus::Subscription, what: &str| {
        while let Some(Some(delivery)) = events.next().now_or_never() {
            if let Delivery::Event(event) = delivery {
                assert!(
                    !matches!(
                        *event.body,
                        EventBody::CatalogChanged(fleet_protocol::Catalog::RemoteControl)
                    ),
                    "unexpected Remote Control notice: {what}"
                );
            }
        }
    };

    // While the effective mode stays Ask, sign-in and sign-out stay quiet.
    sign_in(&kernel.deps.canopy).await;
    kernel.deps.catalogs.flush_now();
    assert_no_remote_notice(&mut events, "initial sign-in at Ask");
    kernel.deps.canopy.sign_out(false).await.unwrap();
    kernel.deps.catalogs.flush_now();
    assert_no_remote_notice(&mut events, "sign-out at Ask");

    // Sign in and raise the Slack permission mode while Remote Control stays off.
    sign_in(&kernel.deps.canopy).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    kernel
        .handle(&ctx, slack_mode("full_access"))
        .await
        .unwrap();
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::FullAccess
    );
    kernel.deps.catalogs.flush_now();
    next_remote_notice(&mut events, "raise Slack permission mode").await;
    drain_notices(&mut events).await;

    // Switching to another account lowers the effective mode to Ask and announces.
    provider.second_account.store(true, Ordering::SeqCst);
    sign_in(&kernel.deps.canopy).await;
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::Ask
    );
    kernel.deps.catalogs.flush_now();
    next_remote_notice(&mut events, "account change lowers effective Slack mode").await;
    drain_notices(&mut events).await;

    // Switching back to the owning account restores FullAccess and announces.
    provider.second_account.store(false, Ordering::SeqCst);
    sign_in(&kernel.deps.canopy).await;
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::FullAccess
    );
    kernel.deps.catalogs.flush_now();
    next_remote_notice(&mut events, "account change restores effective Slack mode").await;
    drain_notices(&mut events).await;

    // Signing out lowers the effective mode to Ask and announces.
    kernel.deps.canopy.sign_out(false).await.unwrap();
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::Ask
    );
    kernel.deps.catalogs.flush_now();
    next_remote_notice(&mut events, "sign-out lowers effective Slack mode").await;
    drain_notices(&mut events).await;

    // Non-owning sign-in and sign-out keep the effective mode at Ask and stay quiet.
    provider.second_account.store(true, Ordering::SeqCst);
    sign_in(&kernel.deps.canopy).await;
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::Ask
    );
    kernel.deps.catalogs.flush_now();
    assert_no_remote_notice(&mut events, "non-owning sign-in at Ask");
    kernel.deps.canopy.sign_out(false).await.unwrap();
    kernel.deps.catalogs.flush_now();
    assert_no_remote_notice(&mut events, "non-owning sign-out at Ask");

    // Signing back in as the owning account restores FullAccess and announces.
    provider.second_account.store(false, Ordering::SeqCst);
    sign_in(&kernel.deps.canopy).await;
    assert_eq!(
        remote.get_remote_messaging().channels["slack"].mode(),
        MessagingMode::FullAccess
    );
    kernel.deps.catalogs.flush_now();
    next_remote_notice(&mut events, "sign-in restores effective Slack mode").await;

    assert!(!remote.get_remote_control().enabled);
    kernel.shutdown().await;
}

pub(crate) fn slack(
    enabled: Option<bool>,
    worktree: Change<WorktreeId>,
    model: Change<String>,
) -> RequestBody {
    RequestBody::SetRemoteMessaging(MessagingChange::Channel {
        channel: MessagingChannel::Slack,
        enabled,
        worktree,
        model,
    })
}

#[tokio::test]
async fn messaging_survives_store_restart() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let worktree = WorktreeId::new();
    let change = slack(
        Some(true),
        Change::Set(worktree),
        Change::Set("small".into()),
    );
    let origin = Origin::production();
    let saved = messaging(&paths, origin.clone(), change).await;
    let settings = messaging(&paths, origin.clone(), RequestBody::GetRemoteMessaging).await;
    assert!(settings.active(MessagingChannel::Slack));
    assert_eq!(settings.channels["slack"].worktree, Some(worktree));
    assert_eq!(settings.channels["slack"].model.as_deref(), Some("small"));
    assert_eq!(settings, saved);
    let keep = slack(Some(false), Change::Keep, Change::Keep);
    let off = messaging(&paths, origin.clone(), keep).await;
    assert_eq!(off.channels["slack"].worktree, Some(worktree));
    assert_eq!(off.channels["slack"].model.as_deref(), Some("small"));
    let clear = slack(None, Change::Reset, Change::Reset);
    let reset = messaging(&paths, origin.clone(), clear).await;
    assert_eq!(reset, RemoteMessaging::default());
    assert_eq!(
        messaging(&paths, origin, RequestBody::GetRemoteMessaging).await,
        reset
    );
}

#[tokio::test]
async fn messaging_keeps_unknown_channels_across_store_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let provider = Provider::new().await;
    let origin = provider.origin.clone();
    let kernel = messaging_kernel(&paths, origin.clone()).await;
    let value = json!({"master":true, "slack_account":"remote-person", "channels":{
        "webhook":{"enabled":true, "worktree":WorktreeId::new(), "extra":1},
        "other":{"model":"small", "options":{"mode":"quiet"}, "permission_mode":{"custom":1}},
        "telegram":{"permission_mode":false},
        "discord":{"permission_mode":null},
        "slack":{"tags":["team"], "permission_mode":"future"}
    }});
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::PutKv {
            key: format!("remote.messaging/{}", origin.key()),
            value: serde_json::to_vec(&value).unwrap(),
        })
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);
    let kernel = messaging_kernel(&paths, origin.clone()).await;
    sign_in(&kernel.deps.canopy).await;
    let remote = kernel.remote_control();
    let visible = json!(remote.get_remote_messaging());
    assert_eq!(visible["channels"]["slack"]["permission_mode"], "ask");
    let reply = remote.deliver_slack("one", "chat", "m", "hi", || true);
    let off = Err("This computer isn't listening for Slack mentions yet.");
    assert_eq!(reply.await, off, "Slack unknown channel");
    kernel.shutdown().await;
    drop(kernel);
    let off = RequestBody::SetRemoteMessaging(MessagingChange::Master { enabled: false });
    let target = slack(Some(true), Change::Set(WorktreeId::new()), Change::Keep);
    for (change, enabled) in [(off, false), (target, true)] {
        messaging(&paths, origin.clone(), change).await;
        let settings = messaging(&paths, origin.clone(), RequestBody::GetRemoteMessaging).await;
        let channels = &settings.channels;
        assert_eq!(channels.len(), 5);
        assert!(channels["webhook"].enabled);
        assert_eq!(channels["other"].model.as_deref(), Some("small"));
        assert!(
            channels["webhook"].extra.get("extra") == Some(&json!(1)),
            "expected webhook field"
        );
        assert_eq!(channels["other"].extra["options"], json!({"mode":"quiet"}));
        let visible = json!(channels);
        assert!(
            visible["webhook"].get("permission_mode").is_none(),
            "Absent webhook mode"
        );
        assert_eq!(
            visible["discord"].get("permission_mode"),
            Some(&Value::Null)
        );
        assert_eq!(visible["other"]["permission_mode"], json!({"custom":1}));
        assert_eq!(visible["telegram"]["permission_mode"], false);
        assert_eq!(visible["slack"]["permission_mode"], "ask");
        assert_eq!(channels["slack"].extra["tags"], json!(["team"]));
        assert_eq!(channels["slack"].enabled, enabled);
        assert!(!settings.master && !settings.active(MessagingChannel::Slack));
        assert!(!channels["telegram"].enabled && !channels["discord"].enabled);
    }
}

#[tokio::test]
async fn messaging_model_uses_trimmed_utf8_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let origin = Origin::production();
    let model = "é".repeat(128);
    let set = |value| slack(None, Change::Keep, Change::Set(value));
    let saved = messaging(&paths, origin.clone(), set(format!(" {model} "))).await;
    assert_eq!(saved.channels["slack"].model.as_ref(), Some(&model));
    let kernel = messaging_kernel(&paths, origin.clone()).await;
    for invalid in [String::new(), " \t\n".into(), format!("{model}a")] {
        let result = kernel.handle(&RequestCtx::internal(), set(invalid)).await;
        assert_eq!(
            result.err().map(|error| error.code),
            Some(ErrorCode::InvalidRequest)
        );
        assert_eq!(kernel.remote_control().get_remote_messaging(), saved);
    }
    kernel.shutdown().await;
    drop(kernel);
    assert_eq!(
        messaging(&paths, origin, RequestBody::GetRemoteMessaging).await,
        saved
    );
}

fn refuse_messaging_writes(paths: &Paths) -> rusqlite::Result<()> {
    rusqlite::Connection::open(&paths.db)?.execute_batch(
        "CREATE TRIGGER watch_messaging BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.messaging/%'
         BEGIN SELECT RAISE(ABORT, 'unexpected settings write'); END;",
    )
}

#[tokio::test]
async fn messaging_unchanged_requests_skip_save_and_notice() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let kernel = messaging_kernel(&paths, Origin::production()).await;
    let ctx = RequestCtx::internal();
    let set = slack(Some(true), Change::Keep, Change::Set("small".into()));
    let saved = kernel.handle(&ctx, set.clone()).await.unwrap();
    kernel.deps.catalogs.flush_now();
    let mut events = messaging_events(&kernel);
    refuse_messaging_writes(&paths).unwrap();
    for body in [set, slack(None, Change::Keep, Change::Keep)] {
        let reply = kernel.handle(&ctx, body).await;
        assert_eq!(reply, Ok(saved.clone()));
        kernel.deps.catalogs.flush_now();
        while let Some(Some(delivery)) = events.next().now_or_never() {
            if let Delivery::Event(event) = delivery {
                assert!(
                    !matches!(
                        *event.body,
                        EventBody::CatalogChanged(fleet_protocol::Catalog::RemoteControl)
                    ),
                    "unexpected remote notice"
                );
            }
        }
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn messaging_get_uses_only_the_daemon_origin() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let first = Origin::parse("http://127.0.0.1:8101").unwrap();
    let second = Origin::parse("http://127.0.0.1:8102").unwrap();
    let change = RequestBody::SetRemoteMessaging(MessagingChange::Master { enabled: false });
    let saved = messaging(&paths, first.clone(), change).await;
    assert!(!saved.master);
    let get = RequestBody::GetRemoteMessaging;
    let other = messaging(&paths, second, get.clone()).await;
    assert_eq!(other, RemoteMessaging::default());
    assert_eq!(messaging(&paths, first, get).await, saved);
}

#[tokio::test]
async fn disabled_snapshot_is_available_without_a_network_or_keychain() {
    let temp = tempfile::tempdir().unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(temp.path().join("fleet")),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let response = kernel
        .handle(&RequestCtx::internal(), RequestBody::GetRemoteControl)
        .await
        .unwrap();
    let ResponseBody::RemoteControl(control) = response else {
        panic!("remote control response")
    };
    assert!(!control.enabled);
    assert_eq!(control.state, RemoteState::Off);
    assert!(control.name.ends_with(" (fleet)"));
    kernel.shutdown().await;
}

#[derive(Clone, Default)]
struct Capture(Arc<parking_lot::Mutex<Vec<u8>>>);
struct CaptureWriter(Capture);
impl std::io::Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = CaptureWriter;
    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(self.clone())
    }
}

// Same loopback HTTP protocol as canopy.rs's provider. Its helpers are private
// to that module; this small provider needs only exchange, revoke and relay mint.
pub(crate) struct Provider {
    pub(crate) origin: Origin,
    status: Arc<AtomicU16>,
    // When set, a sign-in returns another account with another key.
    pub(crate) second_account: Arc<AtomicBool>,
    stop: CancellationToken,
}
impl Provider {
    pub(crate) async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback Canopy provider");
        let origin = Origin::parse(&format!(
            "http://{}",
            listener.local_addr().expect("read provider listen address")
        ))
        .expect("parse loopback provider origin");
        let status = Arc::new(AtomicU16::new(200));
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let task_status = Arc::clone(&status);
        let second_account = Arc::new(AtomicBool::new(false));
        let task_second = Arc::clone(&second_account);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! { () = task_stop.cancelled() => return, result = listener.accept() => result };
                let (stream, _) = accepted.expect("accept Canopy provider connection");
                let status = Arc::clone(&task_status);
                let second = task_second.load(Ordering::SeqCst);
                tokio::spawn(serve(stream, status, second));
            }
        });
        Self {
            origin,
            status,
            second_account,
            stop,
        }
    }
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
async fn serve(mut stream: TcpStream, mint_status: Arc<AtomicU16>, second_account: bool) {
    let mut bytes = Vec::new();
    let (end, length) = loop {
        let mut buffer = [0; 4096];
        let n = stream
            .read(&mut buffer)
            .await
            .expect("read provider request");
        assert_ne!(n, 0);
        bytes.extend_from_slice(&buffer[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end]).expect("decode HTTP request headers");
            let length = headers
                .lines()
                .filter_map(|l| l.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, v)| {
                    v.trim()
                        .parse::<usize>()
                        .expect("parse request content length")
                });
            if bytes.len() >= end + 4 + length {
                break (end, length);
            }
        }
    };
    let head = std::str::from_utf8(&bytes[..end]).expect("decode HTTP request headers");
    let first = head
        .lines()
        .next()
        .expect("HTTP request has a request line");
    let (status, body) = if first.starts_with("POST /api/v1/desktop-app/desktop-auth/token ") {
        (
            200,
            if second_account {
                json!({"token":"csk_remote_test_account", "userApiKey":{"id":"remote-key-2"},"account":{"id":"remote-person-2","email":"remote2@example.com","name":"Other Person","role":"DEVELOPER"},"organizations":[],"teams":[],"capabilities":[],"enforcedSettings":[]})
            } else {
                json!({"token":"csk_remote_test_account", "userApiKey":{"id":"remote-key"},"account":{"id":"remote-person","email":"remote@example.com","name":"Remote Person","role":"DEVELOPER"},"organizations":[],"teams":[],"capabilities":[],"enforcedSettings":[]})
            },
        )
    } else if first.starts_with("DELETE /api/v1/desktop-app/desktop-auth/current-key ") {
        (200, json!({}))
    } else {
        assert!(
            first.starts_with("POST /api/v1/device-relay/token "),
            "unexpected request: {first}"
        );
        assert!(
            head.to_ascii_lowercase()
                .contains("authorization: bearer csk_remote_test_account")
        );
        let request: Value = serde_json::from_slice(&bytes[end + 4..end + 4 + length])
            .expect("decode relay mint request JSON");
        assert_eq!(
            request
                .as_object()
                .expect("mint request is a JSON object")
                .len(),
            1
        );
        assert_eq!(
            request["deviceId"]
                .as_str()
                .expect("mint deviceId is a string")
                .len(),
            22
        );
        let status = mint_status.load(Ordering::SeqCst);
        let body = if status == 200 {
            json!({"token":"relay_test_credential_never_public","relayUrl":"ws://127.0.0.1:1234/relay","expiresAt":"2030-01-01T00:00:00.000Z"})
        } else if status == 401 {
            json!({})
        } else {
            json!({"error":"private provider details", "code":"entitlement_denied"})
        };
        (status, body)
    };
    let body = serde_json::to_vec(&body).expect("encode provider response JSON");
    let header = format!(
        "HTTP/1.1 {status} Stub\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(header.as_bytes())
        .await
        .expect("write provider response headers");
    stream
        .write_all(&body)
        .await
        .expect("write provider response body");
}

#[derive(Debug)]
struct PromptKeys {
    keys: Arc<MemoryKeyStore>,
    answered: parking_lot::Mutex<bool>,
    wake: parking_lot::Condvar,
}
impl KeyStore for PromptKeys {
    fn load(&self) -> Result<Option<SlotKey>, fleet_daemon::secrets::SecretError> {
        let mut answered = self.answered.lock();
        self.wake.wait_while(&mut answered, |ready| !*ready);
        drop(answered);
        self.keys.load()
    }
    fn store(&self, key: &SlotKey) -> Result<(), fleet_daemon::secrets::SecretError> {
        self.keys.store(key)
    }
}

struct Rig {
    temp: TempDir,
    db: Store,
    keys: Arc<MemoryKeyStore>,
    vault: Arc<dyn Vault>,
    bus: EventBus,
    canopy: Arc<CanopyService>,
    remote: Arc<RemoteService>,
    origin: Origin,
}
impl Rig {
    async fn new(origin: Origin) -> Self {
        Self::with_keys(origin, Arc::new(MemoryKeyStore::default())).await
    }
    async fn with_keys(origin: Origin, keys: Arc<MemoryKeyStore>) -> Self {
        let temp = tempfile::tempdir().expect("create remote state fixture directory");
        let db = Store::open(temp.path().join("fleet.db"), StoreConfig::default())
            .expect("open remote state fixture store");
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let vault = Self::vault(&temp, &keys);
        let canopy = Self::open(&db, &vault, &bus, origin.clone()).await;
        let remote = canopy.remote_control();
        Self {
            temp,
            db,
            keys,
            vault,
            bus,
            canopy,
            remote,
            origin,
        }
    }
    fn vault(temp: &TempDir, keys: &Arc<MemoryKeyStore>) -> Arc<dyn Vault> {
        Arc::new(
            SealedVault::new(
                FileVault::open(temp.path().join("vault"))
                    .expect("open remote state fixture vault"),
                keys.clone(),
            )
            .with_retry_after(Duration::ZERO),
        )
    }
    async fn open(
        db: &Store,
        vault: &Arc<dyn Vault>,
        bus: &EventBus,
        origin: Origin,
    ) -> Arc<CanopyService> {
        CanopyService::open(
            db.clone(),
            Arc::clone(vault),
            origin,
            "remote-test",
            CatalogEvents::new(bus.clone(), Duration::ZERO, Duration::ZERO),
            CancellationToken::new(),
        )
        .await
        .expect("open Canopy service with the shared fixture vault")
    }
    async fn reopen(&mut self, origin: Origin) {
        self.canopy.shutdown().await;
        self.vault = Self::vault(&self.temp, &self.keys);
        self.canopy = Self::open(&self.db, &self.vault, &self.bus, origin.clone()).await;
        self.remote = self.canopy.remote_control();
        self.origin = origin;
    }
    async fn sign_in(&self) {
        sign_in(&self.canopy).await;
    }
    async fn enable(&self) {
        self.remote
            .set_remote_control(Some(true), None)
            .await
            .expect("enable Remote Control");
    }
    async fn identity(&self) -> Value {
        self.row("identity")
            .await
            .expect("enabled host has a durable identity")
    }
    async fn row(&self, kind: &str) -> Option<Value> {
        let key = format!("remote.{kind}/{}", self.origin.key());
        self.db
            .read(move |conn| fleet_store::kv::get(conn, &key))
            .await
            .expect("read durable remote state row")
            .map(|bytes| serde_json::from_slice(&bytes).expect("decode durable remote state JSON"))
    }
    fn fail_saves(&self) {
        let conn = rusqlite::Connection::open(self.temp.path().join("fleet.db"))
            .expect("open fixture connection for failing saves");
        conn.execute_batch("CREATE TRIGGER fail_remote BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.devices/%' BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;").expect("install remote save failure trigger");
    }
    fn allow_saves(&self) {
        rusqlite::Connection::open(self.temp.path().join("fleet.db"))
            .expect("open fixture connection for allowing saves")
            .execute_batch("DROP TRIGGER fail_remote")
            .expect("remove remote save failure trigger");
    }
}
pub(crate) async fn sign_in(canopy: &Arc<CanopyService>) {
    let started = canopy.start().await.expect("start fixture Canopy sign-in");
    let state = started
        .authorize_url
        .split('&')
        .find_map(|p| {
            p.strip_prefix("state=")
                .or_else(|| p.split_once("?state=").map(|(_, s)| s))
        })
        .expect("authorize URL contains a sign-in state");
    let result = canopy
        .finish(
            started.attempt,
            format!(
                "{}?code=remote-test-code&state={state}",
                started.redirect_uri
            ),
        )
        .await
        .expect("finish fixture Canopy sign-in");
    assert!(matches!(result, CanopySignInResult::SignedIn { .. }));
}

pub(crate) fn request() -> PairingRequest {
    let identity =
        Identity::from_pkcs8(&Identity::generate_pkcs8().expect("generate controller identity"))
            .expect("load generated controller identity");
    PairingRequest {
        device_id: identity.device_id().as_str().to_owned(),
        public_key: identity.public_key().to_base64url(),
        kind: RemoteKind::Browser,
        name: "Controller".into(),
        platform: "web".into(),
        code: "123456".into(),
    }
}
async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("remote state predicate settles before its deadline");
}
async fn pending(
    remote: &Arc<RemoteService>,
    request: PairingRequest,
) -> (String, tokio::task::JoinHandle<PairingOutcome>) {
    let owner = Arc::clone(remote);
    let task = tokio::spawn(async move { owner.request_pairing(request).await });
    until(|| !remote.get_remote_control().pairing.pending.is_empty()).await;
    (
        remote.get_remote_control().pairing.pending[0]
            .request
            .clone(),
        task,
    )
}
pub(crate) async fn pair(remote: &Arc<RemoteService>, request: PairingRequest) {
    let (id, task) = pending(remote, request).await;
    remote
        .decide_remote_pairing(&id, true)
        .await
        .expect("approve controller pairing");
    assert_eq!(
        task.await
            .expect("pairing task completes without panicking"),
        PairingOutcome::Approved
    );
}

#[tokio::test]
async fn identity_install_id_and_pins_survive_restart_without_leaking_secrets() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    rig.enable().await;
    let run = rig.remote.run().borrow().clone().unwrap();
    let public_identity = rig.identity().await;
    assert_eq!(public_identity["install_id"], run.install_id);
    let decoded = Identity::from_pkcs8(&run.pkcs8).unwrap();
    assert_eq!(
        public_identity["public_key"],
        decoded.public_key().to_base64url()
    );
    assert_eq!(public_identity["device_id"], decoded.device_id().as_str());
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let pin = rig.remote.pinned(&controller.device_id).unwrap();
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    assert_eq!(
        rig.remote.run().borrow().as_ref().unwrap().install_id,
        run.install_id
    );
    rig.reopen(provider.origin.clone()).await;
    assert_eq!(rig.identity().await, public_identity);
    assert_eq!(
        rig.remote.run().borrow().as_ref().unwrap().pkcs8.as_slice(),
        run.pkcs8.as_slice()
    );
    assert_eq!(rig.remote.pinned(&controller.device_id), Some(pin));
    let kv = rig
        .db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT value FROM kv")?;
            let values = stmt
                .query_map([], |r| r.get::<_, Vec<u8>>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(values.concat())
        })
        .await
        .unwrap();
    let encoded = BASE64URL_NOPAD.encode(&run.pkcs8);
    assert!(!kv.windows(encoded.len()).any(|w| w == encoded.as_bytes()));
    assert!(
        !kv.windows(run.pkcs8.len())
            .any(|w| w == run.pkcs8.as_slice())
    );
    let mut event_bytes = Vec::new();
    tokio::task::yield_now().await;
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        event_bytes.extend(serde_json::to_vec(&event.body).unwrap());
    }
    assert!(
        !event_bytes
            .windows(encoded.len())
            .any(|w| w == encoded.as_bytes())
    );
    assert!(!format!("{run:?}").contains(&encoded));
    let entry = format!("canopy/{}/relay-identity", provider.origin.key());
    let raw = FileVault::open(rig.temp.path().join("vault"))
        .unwrap()
        .get(&entry)
        .unwrap()
        .unwrap();
    assert!(raw.expose().starts_with("fleet-sealed:v2:"));
    assert!(!raw.expose().contains(&encoded));
    rig.reopen(Origin::parse("https://other.example").unwrap())
        .await;
    assert_eq!(
        rig.remote.get_remote_control().devices,
        Vec::<fleet_core::remote::RemoteDevice>::new()
    );
    assert!(rig.row("identity").await.is_none());
    rig.enable().await;
    assert_ne!(rig.identity().await, public_identity);
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn refused_key_store_stays_off_and_late_recovery_starts_the_watch() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let identity = rig.identity().await;
    rig.canopy.shutdown().await;
    let prompt = Arc::new(PromptKeys {
        keys: Arc::clone(&rig.keys),
        answered: parking_lot::Mutex::new(false),
        wake: parking_lot::Condvar::new(),
    });
    rig.vault = Arc::new(
        SealedVault::new(
            FileVault::open(rig.temp.path().join("vault")).unwrap(),
            Arc::clone(&prompt) as Arc<dyn KeyStore>,
        )
        .with_load_timeout(Duration::from_millis(10)),
    );
    rig.canopy = Rig::open(&rig.db, &rig.vault, &rig.bus, provider.origin.clone()).await;
    rig.remote = rig.canopy.remote_control();
    let mut run = rig.remote.run();
    assert!(run.borrow().is_none());
    let control = rig.remote.get_remote_control();
    assert!(!control.enabled);
    assert!(matches!(
        control.state,
        RemoteState::Error {
            reason: RemoteErrorReason::StorageUnavailable,
            ..
        }
    ));
    *prompt.answered.lock() = true;
    prompt.wake.notify_all();
    until(|| rig.vault.key_ready()).await;
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(3), run.wait_for(Option::is_some))
        .await
        .expect("late key recovery starts Remote Control before the deadline")
        .expect("the Remote Control watch stays open");
    assert_eq!(rig.identity().await, identity);
    rig.canopy.shutdown().await;

    let keys = Arc::new(MemoryKeyStore::unavailable("synthetic refusal"));
    let rig = Rig::with_keys(provider.origin.clone(), keys).await;
    rig.enable().await;
    assert!(!rig.remote.get_remote_control().enabled);
    assert!(rig.row("identity").await.is_none());
    assert!(rig.remote.run().borrow().is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn pairing_decline_drop_disable_expiry_and_limit_leave_no_pins() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let (id, task) = pending(&rig.remote, request()).await;
    rig.remote.decide_remote_pairing(&id, false).await.unwrap();
    assert_eq!(task.await.unwrap(), PairingOutcome::Declined);
    assert_eq!(
        rig.remote
            .decide_remote_pairing(&id, true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let (_, task) = pending(&rig.remote, request()).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        rig.remote.get_remote_control().pairing.pending,
        Vec::<fleet_core::remote::RemotePairingRequest>::new()
    );
    let (_, task) = pending(&rig.remote, request()).await;
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    assert_eq!(task.await.unwrap(), PairingOutcome::Cancelled);
    rig.enable().await;
    tokio::time::pause();
    let (id, task) = pending(&rig.remote, request()).await;
    tokio::time::advance(Duration::from_secs(181)).await;
    assert_eq!(task.await.unwrap(), PairingOutcome::Expired);
    assert_eq!(
        rig.remote
            .decide_remote_pairing(&id, true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    tokio::time::resume();
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let remote = Arc::clone(&rig.remote);
        tasks.push(tokio::spawn(async move {
            remote.request_pairing(request()).await
        }));
    }
    until(|| rig.remote.get_remote_control().pairing.pending.len() == 16).await;
    assert_eq!(
        rig.remote.request_pairing(request()).await,
        PairingOutcome::Cancelled
    );
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    for task in tasks {
        assert_eq!(task.await.unwrap(), PairingOutcome::Cancelled);
    }
    assert_eq!(
        rig.remote.get_remote_control().devices,
        Vec::<fleet_core::remote::RemoteDevice>::new()
    );
    assert!(rig.row("devices").await.is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn failed_pair_save_answers_failed_and_failed_removal_still_refuses_admission() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let pinned = request();
    pair(&rig.remote, pinned.clone()).await;
    let lease = rig
        .remote
        .admit(&pinned.device_id, &pinned.public_key, pinned.kind)
        .unwrap();
    rig.fail_saves();
    let new = request();
    let (id, task) = pending(&rig.remote, new.clone()).await;
    assert!(rig.remote.decide_remote_pairing(&id, true).await.is_err());
    assert_eq!(task.await.unwrap(), PairingOutcome::Failed);
    assert!(rig.remote.pinned(&new.device_id).is_none());
    let err = rig
        .remote
        .remove_remote_device(&pinned.device_id)
        .await
        .unwrap_err();
    assert!(!err.to_string().contains("synthetic write refusal"));
    assert_eq!(lease.ended().await, LeaseEnd::Revoked);
    assert!(rig.remote.pinned(&pinned.device_id).is_none());
    assert!(matches!(
        rig.remote
            .admit(&pinned.device_id, &pinned.public_key, pinned.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    // The pin is still on disk. A retry must save the removal, and the device
    // must stay removed after a restart.
    assert_eq!(
        rig.row("devices").await.unwrap().as_array().unwrap().len(),
        1
    );
    rig.allow_saves();
    rig.remote
        .remove_remote_device(&pinned.device_id)
        .await
        .expect("a retry saves the removal");
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    let mut rig = rig;
    rig.reopen(provider.origin.clone()).await;
    assert!(rig.remote.pinned(&pinned.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn approval_of_one_device_keeps_another_device_removed_during_its_save() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let removed = request();
    pair(&rig.remote, removed.clone()).await;
    let approved = request();
    let (id, answer) = pending(&rig.remote, approved.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let approval = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    // The approval copies both pins and waits for the database to save them.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let remote = Arc::clone(&rig.remote);
    let device = removed.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&device).await });
    until(|| rig.remote.pinned(&removed.device_id).is_none()).await;
    conn.execute_batch("COMMIT").unwrap();
    approval.await.unwrap().expect("approve the second device");
    removal.await.unwrap().expect("remove the first device");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&removed.device_id).is_none());
    assert!(rig.remote.pinned(&approved.device_id).is_some());
    assert!(matches!(
        rig.remote
            .admit(&removed.device_id, &removed.public_key, removed.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    let devices = rig.row("devices").await.unwrap();
    let ids: Vec<_> = devices
        .as_array()
        .unwrap()
        .iter()
        .map(|pin| pin["device_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, vec![approved.device_id.clone()]);
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn an_approval_that_ends_before_its_save_is_an_error_not_an_approval() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let held = request();
    pair(&rig.remote, held.clone()).await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    // A removal holds the save order while its save waits for the database.
    let remote = Arc::clone(&rig.remote);
    let device = held.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&device).await });
    until(|| rig.remote.pinned(&held.device_id).is_none()).await;
    let remote = Arc::clone(&rig.remote);
    let approval = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // The controller withdraws while the approval waits its turn.
    answer.abort();
    until(|| rig.remote.get_remote_control().pairing.pending.is_empty()).await;
    conn.execute_batch("COMMIT").unwrap();
    removal.await.unwrap().unwrap();
    let error = approval
        .await
        .unwrap()
        .expect_err("an approval that pinned nothing is not a success");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_pairing_that_ends_during_its_save_is_not_pinned_after_a_restart() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    // Every save of the device list that leaves this device out fails: the
    // save that pins it passes, and the repair after the withdrawal fails.
    conn.execute_batch(&format!(
        "CREATE TRIGGER keep_pin BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.devices/%' \
         AND instr(CAST(NEW.value AS TEXT), '{}') = 0 \
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        controller.device_id
    ))
    .unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let approval = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    // The approval waits for the database to save the pin.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // The controller withdraws during that save.
    answer.abort();
    until(|| rig.remote.get_remote_control().pairing.pending.is_empty()).await;
    conn.execute_batch("COMMIT").unwrap();
    assert_eq!(
        approval.await.unwrap().unwrap_err().code,
        ErrorCode::Conflict
    );
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.reopen(provider.origin.clone()).await;
    assert!(
        rig.remote.pinned(&controller.device_id).is_none(),
        "a cancelled pairing pinned the device after a restart"
    );
    assert!(matches!(
        rig.remote.admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind
        ),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

/// Lets every pending catalog flush run, then drops what was delivered, so
/// that the next Remote Control notice belongs to the next change.
async fn drain_notices(events: &mut fleet_daemon::bus::Subscription) {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    while events.next().now_or_never().flatten().is_some() {}
}

/// Waits for the next Remote Control catalog notice; other deliveries are
/// skipped.
async fn next_remote_notice(events: &mut fleet_daemon::bus::Subscription, what: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match events.next().await {
                Some(Delivery::Event(event))
                    if matches!(
                        *event.body,
                        EventBody::CatalogChanged(fleet_protocol::Catalog::RemoteControl)
                    ) =>
                {
                    return;
                }
                Some(_) => {}
                None => panic!("the event stream ended before: {what}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no new Remote Control notice: {what}"));
}

/// Approves request `id` and returns once its final pin save waits for the
/// database, which `conn` holds. The staged save has finished.
async fn approval_at_final_save(
    rig: &Rig,
    id: String,
) -> (
    rusqlite::Connection,
    tokio::task::JoinHandle<fleet_daemon::ServiceResult<fleet_core::remote::RemoteControl>>,
) {
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db"))
        .expect("open a fixture connection to hold the database");
    // Hold the database, so the approval's staged save waits for it.
    conn.execute_batch("BEGIN IMMEDIATE")
        .expect("hold the fixture database");
    let remote = Arc::clone(&rig.remote);
    let approval = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    conn.execute_batch("COMMIT")
        .expect("release the fixture database");
    // Wait for the staged pin without yielding: on this runtime the approval
    // cannot run its final check meanwhile, so the lock below is taken before
    // the final save starts, and the final save waits for it.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let value: Option<Vec<u8>> = conn
            .query_row(
                "SELECT value FROM kv WHERE key LIKE 'remote.devices/%'",
                [],
                |row| row.get(0),
            )
            .ok();
        if value.is_some_and(|value| String::from_utf8_lossy(&value).contains("\"staged\":true")) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the staged pin is saved"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    conn.execute_batch("BEGIN IMMEDIATE")
        .expect("hold the fixture database");
    // The approval passes its final check and waits for the database.
    tokio::time::sleep(Duration::from_millis(50)).await;
    (conn, approval)
}

#[tokio::test]
async fn a_sign_in_to_another_account_ends_the_old_run_and_its_sessions() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    // A sign-in to another account starts while the old key is still held.
    provider.second_account.store(true, Ordering::SeqCst);
    let started = rig.canopy.start().await.expect("start the second sign-in");
    let previous = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .expect("the old account's run still admits before the new sign-in commits");
    let run = rig.remote.run().borrow().as_ref().map(|run| run.generation);
    let state = started
        .authorize_url
        .split('&')
        .find_map(|p| {
            p.strip_prefix("state=")
                .or_else(|| p.split_once("?state=").map(|(_, s)| s))
        })
        .expect("authorize URL contains a sign-in state");
    rig.canopy
        .finish(
            started.attempt,
            format!(
                "{}?code=remote-test-code&state={state}",
                started.redirect_uri
            ),
        )
        .await
        .expect("finish the second sign-in");
    // The new account and key replace the old run and end its sessions.
    assert!(!previous.pin_current());
    tokio::time::timeout(Duration::from_secs(5), previous.ended())
        .await
        .expect("the old account's session ends");
    assert_ne!(
        rig.remote.run().borrow().as_ref().map(|run| run.generation),
        run,
        "the old account's host run keeps running"
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_withdrawn_link_pairing_never_pins_the_device() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let transcript = [41; 32];
    let controller = request();
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let pairing = controller.clone();
    let proof = link_proof(&link, &transcript);
    let caller =
        tokio::spawn(async move { remote.pair_by_proof(pairing, transcript, proof).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // The browser withdraws while the staged save waits.
    caller.abort();
    let _ = caller.await;
    conn.execute_batch("COMMIT").unwrap();
    // The tracked save finishes on its own: wait until no staged pin is left.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM kv WHERE key LIKE 'remote.devices/%'",
                    [],
                    |row| row.get(0),
                )
                .ok();
            if value
                .is_some_and(|value| !String::from_utf8_lossy(&value).contains("\"staged\":true"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the tracked link save finishes");
    assert!(
        rig.remote.pinned(&controller.device_id).is_none(),
        "a withdrawn link pairing pinned the device"
    );
    rig.reopen(provider.origin.clone()).await;
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_host_of_an_older_run_is_refused_admission_and_pairing() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let old = rig
        .remote
        .run()
        .borrow()
        .as_ref()
        .expect("an enabled host has a run")
        .generation;
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    let new = rig
        .remote
        .run()
        .borrow()
        .as_ref()
        .expect("the host runs again")
        .generation;
    assert_ne!(old, new);
    assert!(
        rig.remote
            .admit_for_run(
                old,
                &controller.device_id,
                &controller.public_key,
                controller.kind
            )
            .is_err(),
        "a host of the old run admitted a session"
    );
    assert_eq!(
        rig.remote.request_pairing_for_run(old, request()).await,
        PairingOutcome::Cancelled
    );
    assert!(
        rig.remote
            .admit_for_run(
                new,
                &controller.device_id,
                &controller.public_key,
                controller.kind
            )
            .is_ok()
    );
    rig.canopy.shutdown().await;
}

/// Signs in again through the provider (which may now return another
/// account).
async fn sign_in_again(rig: &Rig) {
    sign_in(&rig.canopy).await;
}

#[tokio::test]
async fn pins_follow_the_account_that_approved_them() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    // Account B: a device paired under account A is not admissible.
    provider.second_account.store(true, Ordering::SeqCst);
    sign_in_again(&rig).await;
    assert!(rig.remote.pinned(&device.device_id).is_none());
    assert_eq!(
        rig.remote.get_remote_control().devices,
        Vec::<fleet_core::remote::RemoteDevice>::new()
    );
    assert!(matches!(
        rig.remote
            .admit(&device.device_id, &device.public_key, device.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    // Back to account A: the device is admitted again.
    provider.second_account.store(false, Ordering::SeqCst);
    sign_in_again(&rig).await;
    assert!(
        rig.remote
            .admit(&device.device_id, &device.public_key, device.kind)
            .is_ok(),
        "account A's own device is admitted again"
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_pin_saved_without_an_account_needs_a_new_approval() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    // Rewrite the saved pin as an older build saved it: with no account.
    let mut devices = rig.row("devices").await.unwrap();
    for pin in devices.as_array_mut().unwrap() {
        pin.as_object_mut().unwrap().remove("account");
    }
    let key = format!("remote.devices/{}", rig.origin.key());
    rusqlite::Connection::open(rig.temp.path().join("fleet.db"))
        .unwrap()
        .execute(
            "UPDATE kv SET value = ?1 WHERE key = ?2",
            rusqlite::params![serde_json::to_vec(&devices).unwrap(), key],
        )
        .unwrap();
    rig.reopen(provider.origin.clone()).await;
    // Fail closed: the old pin is not admitted.
    assert!(rig.remote.pinned(&device.device_id).is_none());
    assert!(matches!(
        rig.remote
            .admit(&device.device_id, &device.public_key, device.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_link_that_expires_during_the_staged_save_pins_nothing() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let transcript = [43; 32];
    let controller = request();
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let pairing = controller.clone();
    let proof = link_proof(&link, &transcript);
    let caller =
        tokio::spawn(async move { remote.pair_by_proof(pairing, transcript, proof).await });
    // The race point: the secret is spent and the staged save waits.
    until(|| {
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    })
    .await;
    // The link's window ends while the staged save waits.
    tokio::time::pause();
    tokio::time::sleep(fleet_relay::pairing::WINDOW + Duration::from_secs(1)).await;
    tokio::time::resume();
    conn.execute_batch("COMMIT").unwrap();
    assert_ne!(caller.await.unwrap(), PairingOutcome::Approved);
    assert!(
        rig.remote.pinned(&controller.device_id).is_none(),
        "an expired link pinned the device"
    );
    rig.reopen(provider.origin.clone()).await;
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_removal_during_a_first_pairings_final_save_removes_the_device() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let (conn, approval) = approval_at_final_save(&rig, id).await;
    // The device is not pinned yet, but its pin is being saved: the removal
    // is not refused as unknown, and it waits for the commit.
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    drain_notices(&mut events).await;
    let remote = Arc::clone(&rig.remote);
    let gone = controller.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&gone).await });
    // The race point: the removal has applied in memory (a new notice), and
    // its save waits for the commit, which waits for the database.
    next_remote_notice(&mut events, "the removal's memory change").await;
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    conn.execute_batch("COMMIT").unwrap();
    removal
        .await
        .unwrap()
        .expect("a removal of a device that is pairing is not 'not found'");
    // Approved on both sides (decision A), then removed.
    approval
        .await
        .unwrap()
        .expect("the approval past its final check wins");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.remote.admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind
        ),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_failed_removal_save_is_shown_and_retried_until_saved() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    rig.fail_saves();
    assert!(
        rig.remote
            .remove_remote_device(&device.device_id)
            .await
            .is_err()
    );
    // The person can see that the removal is not saved yet.
    assert!(matches!(
        rig.remote.get_remote_control().state,
        RemoteState::Error { ref detail, .. } if detail.as_deref() == Some("removal_not_saved")
    ));
    // Storage recovers; the periodic retry saves the removal.
    rig.allow_saves();
    rig.remote.maintain().await;
    assert!(!matches!(
        rig.remote.get_remote_control().state,
        RemoteState::Error { .. }
    ));
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.remote
            .admit(&device.device_id, &device.public_key, device.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_link_pairing_from_an_older_run_is_declined() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let old = rig.remote.run().borrow().as_ref().unwrap().generation;
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    // The person opens a link in the new run; a host of the old run serves it.
    let link = rig.remote.open_remote_pairing().unwrap();
    let transcript = [44; 32];
    let controller = request();
    assert_eq!(
        rig.remote
            .pair_by_proof_for_run(
                old,
                controller.clone(),
                transcript,
                link_proof(&link, &transcript)
            )
            .await,
        PairingOutcome::Declined
    );
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn pairing_the_same_device_under_another_account_keeps_the_first_pin() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    // Account B pairs the same device, then removes it.
    provider.second_account.store(true, Ordering::SeqCst);
    sign_in_again(&rig).await;
    pair(&rig.remote, device.clone()).await;
    rig.remote
        .remove_remote_device(&device.device_id)
        .await
        .expect("account B removes its own pin");
    // Account A's pin is untouched by B's pairing and B's removal.
    provider.second_account.store(false, Ordering::SeqCst);
    sign_in_again(&rig).await;
    assert!(
        rig.remote
            .admit(&device.device_id, &device.public_key, device.kind)
            .is_ok(),
        "another account's pairing or removal erased account A's pin"
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_revoke_through_an_ended_session_removes_nothing() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    let lease = rig
        .remote
        .admit(&device.device_id, &device.public_key, device.kind)
        .unwrap();
    // The session ends (a disable), then Remote Control is on again.
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    assert!(
        rig.remote.revoke(&lease).await.is_err(),
        "an ended session's revoke was accepted"
    );
    assert!(rig.remote.pinned(&device.device_id).is_some());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_failed_removal_during_a_first_pairings_final_save_never_reports_cancelled() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    // Saves of a device list without this device fail: the final save of the
    // pin passes, the removal's save fails.
    rusqlite::Connection::open(rig.temp.path().join("fleet.db"))
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fail_remote BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.devices/%' \
             AND instr(CAST(NEW.value AS TEXT), '{}') = 0 \
             BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
            controller.device_id
        ))
        .unwrap();
    let (conn, approval) = approval_at_final_save(&rig, id).await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    drain_notices(&mut events).await;
    let remote = Arc::clone(&rig.remote);
    let gone = controller.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&gone).await });
    // The race point: the removal has applied in memory (a new notice), and
    // its save waits for the commit, which waits for the database.
    next_remote_notice(&mut events, "the removal's memory change").await;
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    conn.execute_batch("COMMIT").unwrap();
    assert!(removal.await.unwrap().is_err(), "the removal's save fails");
    // Both sides get Approved, never Cancelled with a pin on disk; the
    // device is refused in memory, and the state shows the unsaved removal.
    approval.await.unwrap().expect("the approval wins");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    assert!(matches!(
        rig.remote.get_remote_control().state,
        RemoteState::Error { ref detail, .. } if detail.as_deref() == Some("removal_not_saved")
    ));
    // Storage recovers; the retry saves the removal, and a restart keeps it.
    rig.allow_saves();
    rig.remote.maintain().await;
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.remote.admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind
        ),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_removal_that_cannot_be_saved_announces_its_state() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    rig.fail_saves();
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    drain_notices(&mut events).await;
    let remote = Arc::clone(&rig.remote);
    let gone = device.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&gone).await });
    // The removal applies in memory and announces it; its save waits.
    next_remote_notice(&mut events, "the removal's memory change").await;
    assert!(rig.remote.pinned(&device.device_id).is_none());
    drain_notices(&mut events).await;
    conn.execute_batch("COMMIT").unwrap();
    assert!(removal.await.unwrap().is_err());
    // The save failed and the state changed to removal_not_saved: a new
    // notice tells subscribers to read it again.
    next_remote_notice(&mut events, "the removal_not_saved state").await;
    assert!(matches!(
        rig.remote.get_remote_control().state,
        RemoteState::Error { ref detail, .. } if detail.as_deref() == Some("removal_not_saved")
    ));
    // The retry saves it and the marker clears: another new notice.
    drain_notices(&mut events).await;
    rig.allow_saves();
    rig.remote.maintain().await;
    next_remote_notice(&mut events, "the removal_not_saved state clears").await;
    assert!(!matches!(
        rig.remote.get_remote_control().state,
        RemoteState::Error { .. }
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_removal_during_a_commit_cancels_a_second_approval_queued_behind_it() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    // Two requests from one device.
    let remote = Arc::clone(&rig.remote);
    let first_request = controller.clone();
    let first_answer = tokio::spawn(async move { remote.request_pairing(first_request).await });
    until(|| rig.remote.get_remote_control().pairing.pending.len() == 1).await;
    let first = rig.remote.get_remote_control().pairing.pending[0]
        .request
        .clone();
    let remote = Arc::clone(&rig.remote);
    let second_request = controller.clone();
    let second_answer = tokio::spawn(async move { remote.request_pairing(second_request).await });
    until(|| rig.remote.get_remote_control().pairing.pending.len() == 2).await;
    let second = rig
        .remote
        .get_remote_control()
        .pairing
        .pending
        .iter()
        .map(|request| request.request.clone())
        .find(|id| *id != first)
        .unwrap();
    // The first approval reaches its final save; the second waits behind it.
    let (conn, first_approval) = approval_at_final_save(&rig, first).await;
    let remote = Arc::clone(&rig.remote);
    let deciding = second.clone();
    let second_approval =
        tokio::spawn(async move { remote.decide_remote_pairing(&deciding, true).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // Confirm the race point: the second approval is in the commit queue (a
    // decline of a request that is being decided is a conflict and changes
    // nothing). If it were not queued yet, this decline would fail the test.
    assert_eq!(
        rig.remote
            .decide_remote_pairing(&second, false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict,
        "the second approval is not queued behind the commit"
    );
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    drain_notices(&mut events).await;
    let remote = Arc::clone(&rig.remote);
    let gone = controller.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&gone).await });
    // The race point: the removal has applied in memory (a new notice), and
    // its save waits for the commit, which waits for the database.
    next_remote_notice(&mut events, "the removal's memory change").await;
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    conn.execute_batch("COMMIT").unwrap();
    removal.await.unwrap().expect("remove the device");
    // The first approval passed its final check: Approved, then removed.
    first_approval
        .await
        .unwrap()
        .expect("the first approval wins");
    assert_eq!(first_answer.await.unwrap(), PairingOutcome::Approved);
    // The second approval keeps the old epoch: its final check cancels it.
    assert_eq!(
        second_approval.await.unwrap().unwrap_err().code,
        ErrorCode::Conflict,
        "the queued approval saved the pin again"
    );
    assert_eq!(second_answer.await.unwrap(), PairingOutcome::Cancelled);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.remote.admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind
        ),
        Err(AdmitRefusal::NotPaired)
    ));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_disable_or_sign_out_during_the_final_save_approves_then_refuses_sessions() {
    for sign_out in [false, true] {
        let provider = Provider::new().await;
        let rig = Rig::new(provider.origin.clone()).await;
        rig.sign_in().await;
        rig.enable().await;
        let controller = request();
        let (id, answer) = pending(&rig.remote, controller.clone()).await;
        let (conn, approval) = approval_at_final_save(&rig, id).await;
        // The approval passed its final check: it wins.
        let canopy = Arc::clone(&rig.canopy);
        let remote = Arc::clone(&rig.remote);
        let off = tokio::spawn(async move {
            if sign_out {
                canopy.sign_out(false).await.map(|_| ()).map_err(|_| ())
            } else {
                remote
                    .set_remote_control(Some(false), None)
                    .await
                    .map(|_| ())
                    .map_err(|_| ())
            }
        });
        until(|| {
            matches!(
                rig.remote.get_remote_control().state,
                RemoteState::Off | RemoteState::SignedOut
            )
        })
        .await;
        conn.execute_batch("COMMIT").unwrap();
        off.await.unwrap().expect("disable or sign out");
        // The person and the host get the same outcome.
        approval
            .await
            .unwrap()
            .expect("the approval that passed its final check wins");
        assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
        // The pin is saved. While signed out no account is current, so no pin
        // is visible (pins follow the account); the saved list has it.
        let saved = rig.row("devices").await.unwrap();
        assert!(
            saved
                .as_array()
                .unwrap()
                .iter()
                .any(|pin| pin["device_id"] == json!(controller.device_id)),
            "the approved pin is saved (sign out: {sign_out})"
        );
        // The disable or the sign-out takes effect right after: no session.
        assert!(
            rig.remote
                .admit(
                    &controller.device_id,
                    &controller.public_key,
                    controller.kind
                )
                .is_err(),
            "a session was admitted while off (sign out: {sign_out})"
        );
        if sign_out {
            rig.sign_in().await;
        } else {
            rig.enable().await;
        }
        assert!(
            rig.remote
                .admit(
                    &controller.device_id,
                    &controller.public_key,
                    controller.kind
                )
                .is_ok(),
            "the pin stays, like any pin (sign out: {sign_out})"
        );
        rig.canopy.shutdown().await;
    }
}

#[tokio::test]
async fn a_removal_during_the_final_save_of_a_re_pair_removes_the_device() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    let again = PairingRequest {
        public_key: request().public_key,
        ..device.clone()
    };
    let (id, answer) = pending(&rig.remote, again).await;
    let (conn, approval) = approval_at_final_save(&rig, id).await;
    let remote = Arc::clone(&rig.remote);
    let gone = device.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&gone).await });
    until(|| rig.remote.pinned(&device.device_id).is_none()).await;
    conn.execute_batch("COMMIT").unwrap();
    removal.await.unwrap().expect("remove the device");
    // The approval passed its final check, so it won (decision A): both sides
    // get Approved, and the removal that started during the final save then
    // removes the device. No side is told "not paired" while a pin is saved.
    approval
        .await
        .unwrap()
        .expect("the approval past its final check wins");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&device.device_id).is_none());
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.reopen(provider.origin.clone()).await;
    assert!(rig.remote.pinned(&device.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_failed_re_pair_keeps_the_existing_pin() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let device = request();
    pair(&rig.remote, device.clone()).await;
    // The same device pairs again with a new key, and the final save fails.
    let again = PairingRequest {
        public_key: request().public_key,
        ..device.clone()
    };
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_final BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.devices/%' \
         AND instr(CAST(NEW.value AS TEXT), '\"staged\":true') = 0 \
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
    )
    .unwrap();
    let (id, answer) = pending(&rig.remote, again.clone()).await;
    assert!(rig.remote.decide_remote_pairing(&id, true).await.is_err());
    assert_eq!(answer.await.unwrap(), PairingOutcome::Failed);
    assert_eq!(
        rig.remote.pinned(&device.device_id).unwrap().public_key,
        device.public_key
    );
    rig.reopen(provider.origin.clone()).await;
    assert_eq!(
        rig.remote
            .pinned(&device.device_id)
            .expect("the existing pairing survives a failed re-pair")
            .public_key,
        device.public_key
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn an_expiry_before_the_final_check_cancels_on_both_sides() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let approval = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // The three-minute deadline passes while the staged save waits, before
    // the final check.
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(181)).await;
    tokio::time::resume();
    conn.execute_batch("COMMIT").unwrap();
    assert_eq!(
        approval.await.unwrap().unwrap_err().code,
        ErrorCode::Conflict,
        "an expiry before the final check cancels (decision A)"
    );
    assert_ne!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn an_expiry_during_the_final_save_approves_on_both_sides() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let (conn, approval) = approval_at_final_save(&rig, id).await;
    // The deadline passes after the final check, while the final save waits.
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(181)).await;
    tokio::time::resume();
    conn.execute_batch("COMMIT").unwrap();
    approval
        .await
        .unwrap()
        .expect("an approval past its final check wins");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&controller.device_id).is_some());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn a_second_approval_reports_the_first_approvals_outcome() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let first_id = id.clone();
    let first = tokio::spawn(async move { remote.decide_remote_pairing(&first_id, true).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // Two `fleet remote pair` runs show the same request; both approve.
    let remote = Arc::clone(&rig.remote);
    let second = tokio::spawn(async move { remote.decide_remote_pairing(&id, true).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    conn.execute_batch("COMMIT").unwrap();
    first
        .await
        .unwrap()
        .expect("the first approval pairs the device");
    second
        .await
        .unwrap()
        .expect("the second approval reports the pairing, not a conflict");
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(rig.remote.pinned(&controller.device_id).is_some());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn an_enable_that_a_disable_overtakes_never_saves_enabled() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let held = request();
    pair(&rig.remote, held.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE settings_log (value BLOB NOT NULL); \
         CREATE TRIGGER log_settings BEFORE INSERT ON kv WHEN NEW.key LIKE 'remote.settings/%' \
         BEGIN INSERT INTO settings_log VALUES (NEW.value); END;",
    )
    .unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    // A removal holds the save order while its save waits for the database.
    let remote = Arc::clone(&rig.remote);
    let device = held.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&device).await });
    until(|| rig.remote.pinned(&held.device_id).is_none()).await;
    // The enable reads its revision first; the disable starts after it.
    let remote = Arc::clone(&rig.remote);
    let enable = tokio::spawn(async move { remote.set_remote_control(Some(true), None).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let remote = Arc::clone(&rig.remote);
    let disable = tokio::spawn(async move { remote.set_remote_control(Some(false), None).await });
    until(|| !rig.remote.get_remote_control().enabled).await;
    conn.execute_batch("COMMIT").unwrap();
    removal.await.unwrap().unwrap();
    enable.await.unwrap().unwrap();
    disable.await.unwrap().unwrap();
    let log: Vec<Value> = conn
        .prepare("SELECT value FROM settings_log ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|value| serde_json::from_slice(&value.unwrap()).unwrap())
        .collect();
    assert_eq!(log.len(), 2, "{log:?}");
    // A crash between the two saves must not leave Remote Control on.
    assert!(
        log.iter()
            .all(|settings| settings["enabled"] == json!(false)),
        "a save after the disable started kept enabled: {log:?}"
    );
    assert!(!rig.remote.get_remote_control().enabled);
    rig.reopen(provider.origin.clone()).await;
    assert!(!rig.remote.get_remote_control().enabled);
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn removal_during_approval_save_cancels_and_repairs_the_durable_pin() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let deciding_id = id.clone();
    let approval =
        tokio::spawn(async move { remote.decide_remote_pairing(&deciding_id, true).await });
    // The first worker has no await between setting `deciding` and queueing the save.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert_eq!(
        rig.remote
            .decide_remote_pairing(&id, false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let remote = Arc::clone(&rig.remote);
    let device = controller.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&device).await });
    until(|| rig.remote.pinned(&controller.device_id).is_none()).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    // The removal does not answer the saving request itself.
    assert!(
        !answer.is_finished(),
        "the host was answered before the commit"
    );
    conn.execute_batch("COMMIT").unwrap();
    // The commit answers the host after the save: not paired, as the person
    // is told.
    assert_eq!(answer.await.unwrap(), PairingOutcome::Cancelled);
    assert_eq!(
        approval.await.unwrap().unwrap_err().code,
        ErrorCode::Conflict,
        "a cancelled approval is not a success"
    );
    removal.await.unwrap().unwrap();
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn admission_rechecks_revocation_and_leases_end_with_the_right_reason() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let pin = rig.remote.pinned(&controller.device_id).unwrap();
    assert!(matches!(
        rig.remote.admit(&pin.device_id, "wrong-key", pin.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    assert!(matches!(
        rig.remote
            .admit(&pin.device_id, &pin.public_key, RemoteKind::Hosted),
        Err(AdmitRefusal::NotPaired)
    ));
    let first = rig
        .remote
        .admit(&pin.device_id, &pin.public_key, pin.kind)
        .unwrap();
    let second = rig
        .remote
        .admit(&pin.device_id, &pin.public_key, pin.kind)
        .unwrap();
    rig.remote.disconnect_remote_session(first.id()).unwrap();
    assert_eq!(first.ended().await, LeaseEnd::Disconnected);
    let sessions = rig.remote.get_remote_control().sessions;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session, second.id());
    assert!(second.ended().now_or_never().is_none());
    assert_eq!(rig.remote.pinned(&pin.device_id), Some(pin.clone()));
    assert_eq!(rig.remote.pinned_by_key(&pin.public_key), Some(pin.clone()));
    rig.remote
        .remove_remote_device(&pin.device_id)
        .await
        .unwrap();
    assert_eq!(second.ended().await, LeaseEnd::Revoked);
    assert!(matches!(
        rig.remote.admit(&pin.device_id, &pin.public_key, pin.kind),
        Err(AdmitRefusal::NotPaired)
    ));
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let lease = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    let other = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    assert_eq!(lease.ended().await, LeaseEnd::Disabled);
    assert_eq!(other.ended().await, LeaseEnd::Disabled);
    assert!(rig.remote.run().borrow().is_none());
    rig.enable().await;
    let lease = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    drop(lease);
    assert_eq!(
        rig.remote.get_remote_control().sessions,
        Vec::<fleet_core::remote::RemoteSession>::new()
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn self_revoke_keeps_only_the_requesting_lease_until_its_caller_closes() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let pin = &controller;
    let prior = rig.remote.admit(&pin.device_id, &pin.public_key, pin.kind);
    let prior = prior.unwrap();
    pair(&rig.remote, controller.clone()).await;
    assert!(!prior.pin_current());
    let requesting = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    let other = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    assert!(requesting.pin_current());
    rig.remote.revoke(&requesting).await.unwrap();
    assert!(!requesting.pin_current() && !other.pin_current());
    assert_eq!(other.ended().await, LeaseEnd::Revoked);
    assert!(requesting.ended().now_or_never().is_none());
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    drop(requesting);
    assert_eq!(
        rig.remote.get_remote_control().sessions,
        Vec::<fleet_core::remote::RemoteSession>::new()
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn mint_maps_success_refusals_server_failure_and_expiry_without_public_tokens() {
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(capture.clone())
        .finish();
    tempfile::keep_log_lines();
    let _tracing = tracing::subscriber::set_default(subscriber);
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let minted = rig.remote.mint_relay_token().await.unwrap();
    assert_eq!(minted.token.as_str(), "relay_test_credential_never_public");
    assert_eq!(minted.expires_at.0, 1_893_456_000_000);
    assert!(!format!("{minted:?}").contains(minted.token.as_str()));
    for (status, expected) in [
        (
            403,
            MintFailure::Refused {
                code: Some("entitlement_denied".into()),
            },
        ),
        (500, MintFailure::Unavailable),
        (401, MintFailure::SignedOut),
    ] {
        provider.status.store(status, Ordering::SeqCst);
        let failure = rig.remote.mint_relay_token().await.unwrap_err();
        assert_eq!(failure, expected);
        assert!(!format!("{failure:?}").contains(minted.token.as_str()));
    }
    assert!(rig.remote.run().borrow().is_none());
    assert_eq!(
        rig.remote.get_remote_control().state,
        RemoteState::SignedOut
    );
    let log = String::from_utf8_lossy(&capture.0.lock()).into_owned();
    assert!(log.contains("applied schema migration"), "no log capture");
    assert!(!log.contains(minted.token.as_str()));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn rename_follows_watch_without_restarting_and_host_state_stays_memory_only() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.enable().await;
    assert_eq!(
        rig.remote.get_remote_control().state,
        RemoteState::SignedOut
    );
    rig.sign_in().await;
    let generation = rig.remote.run().borrow().as_ref().unwrap().generation;
    let mut names = rig.remote.name();
    rig.remote
        .set_remote_control(None, Some("  My fleet host  ".into()))
        .await
        .unwrap();
    names.changed().await.unwrap();
    assert_eq!(*names.borrow(), "My fleet host");
    assert_eq!(
        rig.remote.run().borrow().as_ref().unwrap().generation,
        generation
    );
    rig.remote.report_state(RemoteState::Online);
    assert_eq!(rig.remote.get_remote_control().state, RemoteState::Online);
    for (detail, retained) in [
        ("entitlement_denied".to_owned(), true),
        ("a0_.-".to_owned(), true),
        ("a".repeat(64), true),
        (String::new(), false),
        ("a".repeat(65), false),
        ("UPPERCASE".to_owned(), false),
        ("private provider text".to_owned(), false),
        ("accenté".to_owned(), false),
        ("code\n".to_owned(), false),
    ] {
        rig.remote.report_state(RemoteState::Error {
            reason: RemoteErrorReason::RelayTokenRefused,
            detail: Some(detail.clone()),
        });
        assert_eq!(
            rig.remote.get_remote_control().state,
            RemoteState::Error {
                reason: RemoteErrorReason::RelayTokenRefused,
                detail: retained.then_some(detail),
            }
        );
    }
    for name in [" ".to_owned(), "a".repeat(121)] {
        assert_eq!(
            rig.remote
                .set_remote_control(None, Some(name))
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidRequest
        );
    }
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    assert!(rig.remote.run().borrow().as_ref().unwrap().generation > generation);
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn kernel_dispatch_and_restart_keep_identity_and_pins_in_the_shared_sealed_vault() {
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    // test_support uses the process-wide shared MemoryKeyStore, as canopy.rs does.
    let open = || {
        fleet_daemon::test_support::open(
            paths.clone(),
            DaemonConfig {
                canopy_origin: provider.origin.clone(),
                ..DaemonConfig::default()
            },
            DriverRegistry::new(),
            Supervisor::new(),
        )
    };
    let kernel = open().await.unwrap();
    let ctx = RequestCtx::internal();
    sign_in(&kernel.deps.canopy).await;
    kernel
        .handle(
            &ctx,
            RequestBody::SetRemoteControl {
                enabled: Some(true),
                name: Some("Kernel host".into()),
            },
        )
        .await
        .unwrap();
    let remote = kernel.remote_control();
    let opened = kernel
        .handle(&ctx, RequestBody::OpenRemotePairing)
        .await
        .unwrap();
    let ResponseBody::RemotePairingLink(link) = opened else {
        panic!("pairing link response")
    };
    assert_eq!(
        remote.get_remote_control().pairing.link_expires_at,
        Some(link.expires_at)
    );
    assert_eq!(
        kernel
            .handle(&ctx, RequestBody::CloseRemotePairing)
            .await
            .unwrap(),
        ResponseBody::Ok
    );
    assert!(
        remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    );
    let run = remote.run().borrow().clone().unwrap();
    let controller = request();
    let (id, answer) = pending(&remote, controller.clone()).await;
    kernel
        .handle(
            &ctx,
            RequestBody::DecideRemotePairing {
                request: id,
                approve: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    let pin = remote.pinned(&controller.device_id).unwrap();
    let before = kernel.deps.credentials.authority_generation();
    let extra = remote.admit(&pin.device_id, &pin.public_key, pin.kind);
    drop(extra.unwrap());
    assert!(kernel.deps.credentials.authority_settled(before));
    let lease = remote
        .admit(&pin.device_id, &pin.public_key, pin.kind)
        .unwrap();
    let before = kernel.deps.credentials.authority_generation();
    kernel
        .handle(
            &ctx,
            RequestBody::DisconnectRemoteSession {
                session: lease.id().to_owned(),
            },
        )
        .await
        .unwrap();
    assert_eq!(lease.ended().await, LeaseEnd::Disconnected);
    assert!(kernel.deps.credentials.authority_settled(before));
    kernel.shutdown().await;
    let kernel = open().await.unwrap();
    let restored = kernel.remote_control();
    assert_eq!(restored.pinned(&pin.device_id), Some(pin.clone()));
    let after = restored.run().borrow().clone().unwrap();
    assert_eq!(after.install_id, run.install_id);
    assert_eq!(after.pkcs8.as_slice(), run.pkcs8.as_slice());
    let before = kernel.deps.credentials.authority_generation();
    kernel
        .handle(
            &ctx,
            RequestBody::RemoveRemoteDevice {
                device: pin.device_id.clone(),
            },
        )
        .await
        .unwrap();
    assert!(restored.pinned(&pin.device_id).is_none());
    assert!(kernel.deps.credentials.authority_settled(before));
    kernel.shutdown().await;
}

#[tokio::test]
async fn removed_device_can_pair_again_and_be_admitted_in_the_same_run() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    let previous = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    rig.remote
        .remove_remote_device(&controller.device_id)
        .await
        .unwrap();
    assert_eq!(previous.ended().await, LeaseEnd::Revoked);
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    assert!(matches!(
        rig.remote.admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind
        ),
        Err(AdmitRefusal::NotPaired)
    ));

    pair(&rig.remote, controller.clone()).await;
    let lease = rig
        .remote
        .admit(
            &controller.device_id,
            &controller.public_key,
            controller.kind,
        )
        .unwrap();
    assert!(lease.ended().now_or_never().is_none());
    assert_eq!(rig.remote.get_remote_control().devices.len(), 1);
    assert_eq!(
        rig.row("devices").await.unwrap().as_array().unwrap().len(),
        1
    );
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn removing_an_unpaired_device_returns_not_found_without_changing_anything() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let (id, answer) = pending(&rig.remote, controller.clone()).await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1)).await;
    while events.next().now_or_never().is_some() {}
    rig.db.flush().await.unwrap();
    let before = rig.remote.get_remote_control();
    let saved = rig.row("devices").await;
    let ops = rig.db.stats().ops;
    assert_eq!(
        rig.remote
            .decide_remote_pairing("unknown", true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        rig.remote
            .disconnect_remote_session("unknown")
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let error = rig
        .remote
        .remove_remote_device(&controller.device_id)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::NotFound);
    assert_eq!(error.message, "Remote device not found");
    assert_eq!(rig.remote.get_remote_control(), before);
    assert_eq!(rig.row("devices").await, saved);
    assert_eq!(rig.db.stats().ops, ops);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(events.next().now_or_never().is_none());
    rig.remote.decide_remote_pairing(&id, true).await.unwrap();
    assert_eq!(answer.await.unwrap(), PairingOutcome::Approved);
    assert!(
        rig.remote
            .admit(
                &controller.device_id,
                &controller.public_key,
                controller.kind
            )
            .is_ok()
    );
    rig.canopy.shutdown().await;
}

fn link_proof(link: &fleet_core::remote::RemotePairingLink, transcript: &[u8; 32]) -> String {
    let (_, fragment) = link
        .link
        .split_once('#')
        .expect("pairing link has a fragment");
    let decoded = fleet_relay::pairing::parse_pairing_fragment(&format!("#{fragment}"))
        .expect("decode the host pairing link");
    fleet_relay::pairing::proof(&decoded.secret, transcript)
}

async fn refused_proof(rig: &Rig, controller: PairingRequest, transcript: [u8; 32], proof: String) {
    // Flush earlier catalog notices before observing this refusal.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .expect("subscribe to remote catalog notices");
    rig.db.flush().await.expect("flush earlier remote writes");
    let ops = rig.db.stats().ops;
    assert_eq!(
        rig.remote
            .pair_by_proof(controller, transcript, proof)
            .await,
        PairingOutcome::Declined
    );
    assert_eq!(
        rig.remote.get_remote_control().pairing.pending,
        Vec::<fleet_core::remote::RemotePairingRequest>::new()
    );
    assert_eq!(rig.db.stats().ops, ops);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(events.next().now_or_never().is_none());
}

#[tokio::test]
async fn browser_link_pins_once_and_invalid_proofs_never_ask_or_announce() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    assert!(rig.remote.open_remote_pairing().is_err());
    rig.enable().await;
    assert!(rig.remote.open_remote_pairing().is_err());
    rig.sign_in().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let identity = rig.identity().await;
    let (_, fragment) = link.link.split_once('#').unwrap();
    let decoded = fleet_relay::pairing::parse_pairing_fragment(&format!("#{fragment}")).unwrap();
    assert_eq!(
        decoded.device_id.as_str(),
        identity["device_id"].as_str().unwrap()
    );
    assert!(
        link.link
            .starts_with(&format!("{}/portal/pair#", provider.origin.as_str()))
    );
    assert_eq!(
        rig.remote.get_remote_control().pairing.link_expires_at,
        Some(link.expires_at)
    );
    assert!((599_000..=600_000).contains(&(link.expires_at.0 - fleet_core::Timestamp::now().0)));
    let transcript = [31; 32];
    let controller = request();
    let wrong = fleet_relay::pairing::PairingSecret::generate().unwrap();
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        fleet_relay::pairing::proof(&wrong, &transcript),
    )
    .await;
    refused_proof(
        &rig,
        controller.clone(),
        [32; 32],
        link_proof(&link, &transcript),
    )
    .await;
    let mut hosted = controller.clone();
    hosted.kind = RemoteKind::Hosted;
    refused_proof(&rig, hosted, transcript, link_proof(&link, &transcript)).await;
    assert_eq!(
        rig.remote
            .pair_by_proof(
                controller.clone(),
                transcript,
                link_proof(&link, &transcript)
            )
            .await,
        PairingOutcome::Approved
    );
    assert!(
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    );
    let pin = rig.remote.pinned(&controller.device_id).unwrap();
    assert_eq!(rig.remote.pinned_by_key(&controller.public_key), Some(pin));
    assert_eq!(
        rig.row("devices").await.unwrap()[0]["public_key"],
        controller.public_key
    );
    refused_proof(&rig, controller, transcript, link_proof(&link, &transcript)).await;
    assert_eq!(rig.remote.get_remote_control().devices.len(), 1);
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn close_reopen_expiry_disable_signout_and_restart_invalidate_links() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    let transcript = [34; 32];
    let link = rig.remote.open_remote_pairing().unwrap();
    rig.remote.close_remote_pairing();
    rig.remote.close_remote_pairing();
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&link, &transcript),
    )
    .await;
    let old = rig.remote.open_remote_pairing().unwrap();
    let link = rig.remote.open_remote_pairing().unwrap();
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&old, &transcript),
    )
    .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(600)).await;
    assert!(
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    );
    tokio::time::resume();
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&link, &transcript),
    )
    .await;
    let link = rig.remote.open_remote_pairing().unwrap();
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    rig.enable().await;
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&link, &transcript),
    )
    .await;
    let link = rig.remote.open_remote_pairing().unwrap();
    rig.reopen(provider.origin.clone()).await;
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&link, &transcript),
    )
    .await;
    let link = rig.remote.open_remote_pairing().unwrap();
    provider.status.store(401, Ordering::SeqCst);
    assert_eq!(
        rig.remote.mint_relay_token().await.unwrap_err(),
        MintFailure::SignedOut
    );
    assert!(rig.remote.open_remote_pairing().is_err());
    rig.sign_in().await;
    refused_proof(
        &rig,
        controller.clone(),
        transcript,
        link_proof(&link, &transcript),
    )
    .await;
    let link = rig.remote.open_remote_pairing().unwrap();
    rig.canopy.sign_out(false).await.unwrap();
    rig.sign_in().await;
    refused_proof(&rig, controller, transcript, link_proof(&link, &transcript)).await;
    assert!(rig.row("devices").await.is_none());
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn failed_proof_save_spends_the_link() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let controller = request();
    let transcript = [35; 32];
    rig.fail_saves();
    assert_eq!(
        rig.remote
            .pair_by_proof(
                controller.clone(),
                transcript,
                link_proof(&link, &transcript)
            )
            .await,
        PairingOutcome::Failed
    );
    assert!(rig.remote.pinned_by_key(&controller.public_key).is_none());
    assert!(rig.row("devices").await.is_none());
    refused_proof(&rig, controller, transcript, link_proof(&link, &transcript)).await;
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn removal_during_proof_save_wins_and_key_lookup_hides_the_pin() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let controller = request();
    pair(&rig.remote, controller.clone()).await;
    assert!(rig.remote.pinned_by_key(&controller.public_key).is_some());
    let link = rig.remote.open_remote_pairing().unwrap();
    let transcript = [36; 32];
    let proof = link_proof(&link, &transcript);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let candidate = controller.clone();
    let approval =
        tokio::spawn(async move { remote.pair_by_proof(candidate, transcript, proof).await });
    until(|| {
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    })
    .await;
    let remote = Arc::clone(&rig.remote);
    let device = controller.device_id.clone();
    let removal = tokio::spawn(async move { remote.remove_remote_device(&device).await });
    until(|| rig.remote.pinned_by_key(&controller.public_key).is_none()).await;
    conn.execute_batch("COMMIT").unwrap();
    assert_eq!(approval.await.unwrap(), PairingOutcome::Cancelled);
    removal.await.unwrap().unwrap();
    assert!(rig.remote.pinned(&controller.device_id).is_none());
    assert!(rig.remote.pinned_by_key(&controller.public_key).is_none());
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn disable_during_proof_save_repairs_the_pin() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let controller = request();
    let transcript = [37; 32];
    let proof = link_proof(&link, &transcript);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let candidate = controller.clone();
    let approval =
        tokio::spawn(async move { remote.pair_by_proof(candidate, transcript, proof).await });
    until(|| {
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    })
    .await;
    let remote = Arc::clone(&rig.remote);
    let disable = tokio::spawn(async move { remote.set_remote_control(Some(false), None).await });
    until(|| !rig.remote.get_remote_control().enabled).await;
    conn.execute_batch("COMMIT").unwrap();
    assert_eq!(approval.await.unwrap(), PairingOutcome::Cancelled);
    disable.await.unwrap().unwrap();
    assert!(rig.remote.pinned_by_key(&controller.public_key).is_none());
    assert_eq!(rig.row("devices").await.unwrap(), json!([]));
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn dropping_proof_future_after_spend_keeps_the_link_spent_and_pins_nothing() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let link = rig.remote.open_remote_pairing().unwrap();
    let controller = request();
    let transcript = [38; 32];
    let proof = link_proof(&link, &transcript);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let remote = Arc::clone(&rig.remote);
    let candidate = controller.clone();
    let approval =
        tokio::spawn(async move { remote.pair_by_proof(candidate, transcript, proof).await });
    until(|| {
        rig.remote
            .get_remote_control()
            .pairing
            .link_expires_at
            .is_none()
    })
    .await;
    approval.abort();
    assert!(approval.await.unwrap_err().is_cancelled());
    conn.execute_batch("COMMIT").unwrap();
    // The caller withdrew: the tracked save finishes and cancels at the final
    // check, so the device is never pinned and the link stays spent.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM kv WHERE key LIKE 'remote.devices/%'",
                    [],
                    |row| row.get(0),
                )
                .ok();
            if value
                .is_some_and(|value| !String::from_utf8_lossy(&value).contains("\"staged\":true"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the tracked link save finishes");
    assert!(rig.remote.pinned_by_key(&controller.public_key).is_none());
    refused_proof(&rig, controller, transcript, link_proof(&link, &transcript)).await;
    rig.canopy.shutdown().await;
}

#[tokio::test]
async fn pairing_link_stays_out_of_kv_events_logs_errors_and_public_state() {
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(capture.clone())
        .finish();
    tempfile::keep_log_lines();
    let _tracing = tracing::subscriber::set_default(subscriber);
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    rig.sign_in().await;
    rig.enable().await;
    let mut events = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let link = rig.remote.open_remote_pairing().unwrap();
    let secret = link.link.split_once("&secret=").unwrap().1;
    let open_state = serde_json::to_string(&rig.remote.get_remote_control()).unwrap();
    let transcript = [39; 32];
    rig.fail_saves();
    assert_eq!(
        rig.remote
            .pair_by_proof(request(), transcript, link_proof(&link, &transcript))
            .await,
        PairingOutcome::Failed
    );
    rig.remote
        .set_remote_control(Some(false), None)
        .await
        .unwrap();
    let error = rig.remote.open_remote_pairing().unwrap_err();
    let kv = rig
        .db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT value FROM kv")?;
            let values = stmt
                .query_map([], |r| r.get::<_, Vec<u8>>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(values.concat())
        })
        .await
        .unwrap();
    let mut public = vec![
        open_state,
        String::from_utf8_lossy(&kv).into_owned(),
        serde_json::to_string(&rig.remote.get_remote_control()).unwrap(),
        format!("{error:?} {error} {link:?}"),
    ];
    tokio::time::sleep(Duration::from_millis(1)).await;
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        public.push(serde_json::to_string(&event.body).unwrap());
    }
    let log = String::from_utf8_lossy(&capture.0.lock()).into_owned();
    assert!(log.contains("applied schema migration"), "no log capture");
    public.push(log);
    for text in public {
        assert!(!text.contains(&link.link));
        assert!(!text.contains(secret));
    }
    rig.canopy.shutdown().await;
}
