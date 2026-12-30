use super::*;
use crate::{MintedToken, RelayTrust, RevokeFailed};
use fleet_core::remote::{AdmitRefusal, PinRecord};
use fleet_relay::Identity;
use futures::FutureExt;
use serde_json::json;

tokio::task_local! {
    pub(super) static NOW: u64;
}

struct Admission {
    outcome: &'static str,
    delivered: AtomicBool,
    revoked: AtomicBool,
}

struct Receiver(watch::Sender<Value>, manager::SecureSession);

impl Transport for Receiver {
    fn send(&self, message: &Value) -> Result<(), rpc::SendError> {
        self.1.send(message)?;
        self.0.send_replace(message.clone());
        Ok(())
    }

    fn close(&self, _: CloseReason) {}
}

impl Lease for Admission {
    fn id(&self) -> &'static str {
        "owner"
    }

    fn pin_current(&self) -> bool {
        true
    }

    fn ended(&self) -> std::pin::Pin<Box<dyn Future<Output = LeaseEnd> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn end(&self) -> Option<LeaseEnd> {
        self.revoked
            .load(Ordering::Acquire)
            .then_some(LeaseEnd::Revoked)
    }
}

fn unexpected_call<Output>() -> std::future::Ready<Output> {
    unreachable!()
}

impl HostEnv for Admission {
    fn messaging_active(&self, channel: MessagingChannel) -> bool {
        channel == MessagingChannel::Slack
    }

    fn deliver_slack(
        &self,
        owner: &str,
        id: &str,
        _: &Value,
        active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> impl Future<Output = Result<Value, &'static str>> + Send {
        assert_eq!(owner, self.id());
        assert!(active(&mut || self
            .delivered
            .store(true, Ordering::Release)));
        if self.outcome == "rejected" {
            return std::future::ready(Err("This remote channel is not available."));
        }
        let mut reply = json!({"commandId":id,"outcome":self.outcome});
        if self.outcome == "applied" {
            reply["delivery"] = json!("accepted");
        }
        std::future::ready(Ok(reply.into()))
    }

    fn identity(&self) -> Arc<Identity> {
        unreachable!()
    }
    fn name(&self) -> watch::Receiver<String> {
        unreachable!()
    }
    fn install_id(&self) -> String {
        unreachable!()
    }
    fn relay_trust(&self) -> RelayTrust {
        unreachable!()
    }
    fn mint_token(&self) -> impl Future<Output = Result<MintedToken, MintFailure>> + Send {
        unexpected_call()
    }
    fn pinned(&self, _: &str) -> Option<PinRecord> {
        unreachable!()
    }
    fn pinned_by_key(&self, _: &str) -> Option<PinRecord> {
        unreachable!()
    }
    fn request_pairing(&self, _: PairingRequest) -> impl Future<Output = PairingOutcome> + Send {
        unexpected_call()
    }
    fn pair_by_proof(
        &self,
        _: PairingRequest,
        _: [u8; 32],
        _: String,
    ) -> impl Future<Output = PairingOutcome> + Send {
        unexpected_call()
    }
    fn daemon(&self) -> fleet_client::Connector {
        unreachable!()
    }
    fn admit(&self, _: &str, _: &str, _: RemoteKind) -> Result<Box<dyn Lease>, AdmitRefusal> {
        unreachable!()
    }
    fn revoke(&self, _: &dyn Lease) -> impl Future<Output = Result<(), RevokeFailed>> + Send {
        unexpected_call()
    }
    fn report_state(&self, _: RemoteState) {
        unreachable!()
    }
}

#[tokio::test]
async fn accepted_slack_reply_after_input_closes_requires_a_current_lease_and_grant() {
    #[derive(Debug)]
    enum Change {
        InputClosed,
        Expired,
        Revoked,
        Draining,
    }
    for (outcome, change) in [
        ("applied", Change::Draining),
        ("applied", Change::InputClosed),
        ("applied", Change::Expired),
        ("applied", Change::Revoked),
        ("already_applied", Change::InputClosed),
        ("rejected", Change::InputClosed),
    ] {
        let (_stub, _host, _client, session) = test_session().await;
        let env = Arc::new(Admission {
            outcome,
            delivered: AtomicBool::new(false),
            revoked: AtomicBool::new(false),
        });
        let (mirror, task) = Mirror::start(env.clone());
        let (outbound, writer) = Outbound::start();
        let handler = Arc::new(HostHandler {
            env: env.clone(),
            session: session.clone(),
            purpose: Purpose::Control,
            kind: DeviceKind::Hosted,
            peer: String::new(),
            public_key: String::new(),
            expires_at_ms: Some(u64::MAX),
            first_party_client: Some(FirstPartyClient::Slack),
            transcript: [0; 32],
            sas: String::new(),
            lease: Some(env.clone()),
            asked: AtomicBool::new(false),
            compatible: AtomicU8::new(1),
            input: Arc::default(),
            revoking: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            eligibility_changes: watch::channel(()).0,
            mirror,
        });
        let (sender, received) = watch::channel(Value::Undefined);
        let replies = Arc::clone(&handler);
        let transport = outbound.session_with_replies(
            Receiver(sender, session.clone()),
            || false,
            move || replies.authorized_for_write(),
            Arc::clone(&handler.input),
        );
        let server = BudgetedHandler { handler, transport };
        let mut slots = Vec::new();
        while let Some(slot) = server.transport.answer().now_or_never() {
            slots.push(slot.unwrap());
        }
        let params = json!({"channel":"chat:command","args":[{"schemaVersion":1,
            "commandId":"one","projectId":"app-advisor","worktreeId":"slack-conversations",
            "command":{"type":"chat.send_message","chatId":"thread","userMessageId":"m","text":"hi"}}]});
        let mut reply = Box::pin(server.request("ipc.invoke".into(), params.into()));
        assert!(reply.as_mut().now_or_never().is_none());
        assert!(env.delivered.load(Ordering::Acquire));
        let _drain = if matches!(change, Change::Draining) {
            let hold = session.hold_drain_for_test().unwrap();
            assert!(session.is_closing() && !session.is_closed());
            Some(hold)
        } else {
            *lock(&server.handler.input.closed) = true;
            None
        };
        let revoked = matches!(change, Change::Revoked);
        let expired = matches!(change, Change::Expired);
        env.revoked.store(revoked, Ordering::Release);
        drop(slots);
        let result = if expired {
            NOW.scope(u64::MAX, reply).await
        } else {
            reply.await
        };
        let refused_reply = revoked || expired || outcome == "rejected";
        if refused_reply {
            assert_eq!(result, Err(refused()), "{outcome} {change:?}");
        } else {
            let value = result.unwrap_or_else(|error| panic!("{outcome} {change:?}: {error:?}"));
            let response = Value::object([
                ("kind", Value::from("response")),
                ("id", Value::Number(1.0)),
                ("ok", Value::Bool(true)),
                ("value", value),
            ]);
            server.transport.send(&response).unwrap();
        }
        drop(server);
        task.stop().await;
        writer.stop().await;
        if !refused_reply {
            let answer = received.borrow().to_json();
            assert_eq!(answer["value"]["outcome"], outcome);
            if outcome == "applied" {
                assert_eq!(answer["value"]["delivery"], "accepted");
            }
        }
    }
}
