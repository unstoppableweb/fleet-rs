//! Per-request context, set by the connection layer (never by the client
//! payload).

use std::sync::Arc;

use fleet_core::SessionId;
use fleet_core::event::Provenance;
use fleet_core::source::{MessageSource, SentSource, clean_label};
use fleet_proc::StartTime;
use fleet_protocol::handshake::{ClientInfo, ClientKind, RemoteController};
use fleet_protocol::request::RequestMeta;
use fleet_protocol::{CallerKind, CallerView};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HoldPolicy {
    #[default]
    Never,
    ImplicitAntigravity,
    NextTurn,
}

/// Who is calling and with what request metadata.
#[derive(Debug, Clone)]
pub struct RequestCtx {
    /// Connection id (daemon-local).
    pub conn: u64,
    /// Client identity from the handshake.
    pub client: ClientInfo,
    /// The connection announced `send_turn.queued_reply` in `Hello`.
    pub queued_turn_replies: bool,
    pub replayed_turn_replies: bool,
    /// The connection accepts held replies.
    pub held_turn_replies: bool,
    /// The connection opted in to a thread-scoped compaction receipt.
    pub compact_thread_reply: bool,
    /// Idempotency key, deadline, trace id.
    pub meta: RequestMeta,
    /// Cancelled when the caller is gone (the connection closed). Work that
    /// would only wait on the caller's behalf (admission queues) gives up;
    /// work already past the point of no return still completes.
    pub cancel: CancellationToken,
    /// Set by the delegation broker for the sessions it starts: a start that
    /// finds the daemon at `max_live_sessions` waits in the delegates' queue
    /// (after people's requests, with no deadline) instead of failing, and
    /// the watch is told when it starts waiting and when it is admitted.
    /// Never set from a client request.
    pub queue: Option<AdmissionQueue>,
    /// Who is asking, as the daemon established it (the peer's process tree
    /// and any session proof; never the client's self-description). See
    /// [`Caller`].
    pub caller: Caller,
    pub direct_proof: bool,
    #[cfg(unix)]
    pub(crate) list_peer: Option<crate::server::ListPeer>,
    pub(crate) tool_credential_generation: Option<u64>,
    pub(crate) local_repair: Option<Arc<LocalRepair>>,
    pub(crate) create_id: Option<SessionId>,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) outside_input_refusal: Option<Arc<std::sync::atomic::AtomicBool>>,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) native_extension: Option<Arc<(SessionId, u64)>>,
}

impl RequestCtx {
    /// A context for in-process callers (tests, internal automation).
    #[must_use]
    pub fn internal() -> Self {
        Self {
            conn: 0,
            client: ClientInfo {
                kind: fleet_protocol::handshake::ClientKind::Other,
                name: "internal".into(),
                version: env!("CARGO_PKG_VERSION").into(),
            },
            queued_turn_replies: false,
            replayed_turn_replies: false,
            held_turn_replies: false,
            compact_thread_reply: true,
            meta: RequestMeta::default(),
            cancel: CancellationToken::new(),
            queue: None,
            caller: Caller::Internal,
            direct_proof: false,
            #[cfg(unix)]
            list_peer: None,
            tool_credential_generation: None,
            local_repair: None,
            create_id: None,
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            outside_input_refusal: None,
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            native_extension: None,
        }
    }

    /// The daemon acting on its own behalf (no client connection): what
    /// [`RequestCtx::internal`] builds. A connection never is.
    #[must_use]
    pub fn is_internal(&self) -> bool {
        matches!(self.caller, Caller::Internal)
    }

    /// A person at a client of their own. In doubt it is an agent: an MCP
    /// bridge of a person speaks for a model.
    pub(crate) fn is_direct_person(&self) -> bool {
        matches!(self.caller, Caller::Person)
            && matches!(self.client.kind, ClientKind::Gui | ClientKind::Cli)
    }

    pub(crate) fn allows_hold(&self) -> bool {
        self.held_turn_replies
            && self.meta.idempotency_key.is_none()
            && (self.meta.next_turn
                || self.meta.hold_if_busy
                    && matches!(self.caller, Caller::Person)
                    && !matches!(self.client.kind, ClientKind::McpStdio | ClientKind::McpHttp))
    }

    pub(crate) fn hold_policy(
        &self,
        input: &fleet_core::event::TurnInput,
        options: &fleet_protocol::request::SendOptions,
        if_busy: fleet_protocol::request::SendTurnIfBusy,
    ) -> crate::error::ServiceResult<HoldPolicy> {
        use crate::error::ServiceError;
        use fleet_core::event::ContentBlock;
        use fleet_protocol::SessionStateKind::{Idle, Parked};

        let eligible = self.allows_hold()
            && self.meta.deadline_ms.is_none()
            && !options.steer
            && input.attachments.is_empty()
            && input
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Text { text } if !text.is_empty()))
            && input
                .content
                .iter()
                .all(|block| matches!(block, ContentBlock::Text { .. }));
        if self.meta.next_turn {
            if !eligible {
                return Err(ServiceError::invalid(
                    "next_turn requires held replies and nonempty plain text without steer, a key or a deadline",
                )
                .not_sent());
            }
            return Ok(HoldPolicy::NextTurn);
        }
        if eligible
            && if_busy.is_queue()
            && matches!(
                options.if_state.as_deref(),
                None | Some([Idle, Parked] | [Parked, Idle])
            )
        {
            Ok(HoldPolicy::ImplicitAntigravity)
        } else {
            Ok(HoldPolicy::Never)
        }
    }

    /// Who a send or steer on this request comes from
    /// (`fleet_core::source`). The verified caller decides; the client kind
    /// (the client's own word in `Hello`) only names the interface within
    /// it. Only the person can be `gui` or keep a `label` (cleaned, display
    /// text only); an agent that claims `gui` is recorded as an agent, an
    /// unverified caller as `unknown`, whatever kind either claims. `None`
    /// for the daemon itself, whose sends take their source from the send
    /// path.
    #[must_use]
    pub fn sent_source(&self, label: Option<&str>) -> Option<SentSource> {
        use fleet_protocol::handshake::ClientKind;
        let kind = self.client.kind;
        let source = match &self.caller {
            Caller::Internal => return None,
            Caller::Person => {
                let source = match kind {
                    ClientKind::Gui => MessageSource::Gui,
                    ClientKind::Cli => MessageSource::Cli { session: None },
                    ClientKind::McpStdio | ClientKind::McpHttp => {
                        MessageSource::Mcp { session: None }
                    }
                    ClientKind::Remote | ClientKind::Other => MessageSource::Unknown,
                };
                return Some(SentSource {
                    source,
                    label: label.and_then(clean_label),
                });
            }
            Caller::Session(SessionCaller {
                session: Some(id), ..
            }) => match kind {
                ClientKind::Cli => MessageSource::Cli { session: Some(*id) },
                ClientKind::McpStdio | ClientKind::McpHttp => {
                    MessageSource::Mcp { session: Some(*id) }
                }
                ClientKind::Gui | ClientKind::Remote | ClientKind::Other => {
                    MessageSource::Agent { from: Some(*id) }
                }
            },
            Caller::Session(SessionCaller { session: None, .. }) => {
                MessageSource::Agent { from: None }
            }
            Caller::Remote(_) => MessageSource::Remote,
            Caller::Unverified { .. } => MessageSource::Unknown,
        };
        Some(SentSource::of(source))
    }
}

#[derive(Debug)]
pub(crate) struct LocalRepair {
    pub(crate) uid: u32,
    pub(crate) serial: std::sync::Arc<parking_lot::Mutex<()>>,
    pub(crate) preview:
        parking_lot::Mutex<Option<std::sync::Arc<crate::sessions::repair::Attempt>>>,
}

#[cfg_attr(
    all(not(any(unix, windows)), not(test)),
    expect(
        dead_code,
        reason = "local repair connections are only constructed by Unix and Windows server transports"
    )
)]
impl LocalRepair {
    pub(crate) fn new(uid: u32) -> Self {
        Self {
            uid,
            serial: std::sync::Arc::new(parking_lot::Mutex::new(())),
            preview: parking_lot::Mutex::new(None),
        }
    }

    pub(crate) fn disconnect(&self, cancel: &tokio_util::sync::CancellationToken) {
        let _serial = self.serial.lock();
        cancel.cancel();
        self.preview.lock().take();
    }
}

/// Who is calling the daemon (ARCHITECTURE §4, "Callers").
///
/// Set once per connection at accept, from the peer's process tree and the
/// handshake's session or remote proof. A remote proof always selects the
/// restricted Remote Control caller. Otherwise authority comes from the tree;
/// a session credential only says which session a caller is (every same-uid process can
/// read another's environment, so a credential is a claim, never authority).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    /// The daemon itself ([`RequestCtx::internal`]); also the broker acting
    /// for its delegates.
    Internal,
    /// The person: a process outside every agent's process tree and Unix
    /// session that proved the socket token (or the agent that started this
    /// daemon, for a daemon of another home started inside a session).
    Person,
    /// An agent: a peer running under a harness process fleetd spawned, or one
    /// that proved a session credential from outside the tree.
    Session(SessionCaller),
    /// The in-process Remote Control host, optionally acting for a controller.
    Remote(RemoteCaller),
    /// A caller the daemon cannot place: a peer it could not classify, an
    /// unknown or disagreeing session proof, or the external HTTP MCP bridge
    /// (whose bearer any same-uid process can read). Never treated as the
    /// person.
    Unverified { conflicting_session_evidence: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpenOrigin {
    Person,
    Agent,
    Internal,
    Scheduler,
    BrokerNotice,
    Unknown,
}

impl OpenOrigin {
    pub(crate) fn from_turn(caller: &Caller, provenance: &Provenance) -> Self {
        match (caller, provenance) {
            (_, Provenance::DelegateNotice { .. }) => Self::BrokerNotice,
            (Caller::Person, Provenance::Human) => Self::Person,
            (Caller::Session(_), _) | (_, Provenance::Agent { .. }) => Self::Agent,
            (Caller::Internal, _) => Self::Internal,
            _ => Self::Unknown,
        }
    }
}

impl Caller {
    pub(crate) fn open_origin(&self) -> OpenOrigin {
        OpenOrigin::from_turn(self, &self.provenance())
    }

    /// Who a socket send or steer from this caller comes from:
    /// `Human` for the person, and for the daemon acting for the person
    /// (`Internal`: in-process clients; the broker passes its own
    /// provenance); `Agent { from }` for an agent attributed to a session;
    /// `System` for an agent no session is attributed to, or a caller fleet
    /// cannot place, and for Remote Control. Only `Human` settles a target's open questions and plan
    /// as answered in chat, or reopens a stopped session.
    #[must_use]
    pub fn provenance(&self) -> fleet_core::event::Provenance {
        use fleet_core::event::Provenance;
        match self {
            Self::Person | Self::Internal => Provenance::Human,
            Self::Session(caller) => caller
                .session
                .map_or(Provenance::System, |from| Provenance::Agent { from }),
            // Later phases decide remote provenance. Hosted controllers must
            // never gain Human provenance from their in-process host.
            Self::Remote(_) | Self::Unverified { .. } => Provenance::System,
        }
    }
}

/// A process identity that distinguishes a live process from a later reuse
/// of the same pid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProcessIdentity {
    /// Process id.
    pub pid: u32,
    /// Opaque process start time from the operating system.
    pub start_time: StartTime,
}

impl Caller {
    /// Returns the caller identity safe to expose in daemon status.
    #[must_use]
    pub fn view(&self) -> CallerView {
        let (kind, session) = match self {
            Self::Internal => (CallerKind::Internal, None),
            Self::Person => (CallerKind::Person, None),
            Self::Session(caller) => (CallerKind::Session, caller.session),
            Self::Remote(_) => (CallerKind::Remote, None),
            Self::Unverified { .. } => (CallerKind::Unverified, None),
        };
        CallerView { kind, session }
    }

    /// The person (or the daemon itself), the only callers person-only
    /// methods accept.
    #[must_use]
    pub fn is_person(&self) -> bool {
        matches!(self, Self::Person | Self::Internal)
    }

    /// The session this caller is attributed to, when the daemon knows it.
    #[must_use]
    pub fn session(&self) -> Option<&SessionId> {
        match self {
            Self::Session(caller) => caller.session.as_ref(),
            _ => None,
        }
    }

    /// A short label for logs (`internal`, `person`, `session`,
    /// `remote`, `unverified`).
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Internal => "internal",
            Self::Person => "person",
            Self::Session(_) => "session",
            Self::Remote(_) => "remote",
            Self::Unverified { .. } => "unverified",
        }
    }
}

/// A Remote Control connection (see [`Caller::Remote`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCaller {
    /// The controller it acts for; `None` for the host's own read mirror.
    /// Its `delegated` flag comes from the host's grant, like the device and
    /// kind. Nothing reads it yet; later phases refuse writes to the
    /// undelegated hosted root by it.
    pub controller: Option<RemoteController>,
}

/// An agent caller (see [`Caller::Session`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCaller {
    /// The session the caller is attributed to: the tree's only session, or
    /// the credential's when the tree agrees (or there is no tree, for a
    /// credential-only caller). `None` when the peer runs under a pooled or
    /// unknown harness process and presented no credential.
    pub session: Option<SessionId>,
    /// Identity of the process whose served sessions bound this agent tree;
    /// `None` for credential-only callers and orphaned agents without a
    /// known harness process.
    pub harness: Option<ProcessIdentity>,
    /// How the daemon knows.
    pub evidence: Evidence,
}

/// How the daemon knows a caller is an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// Its process tree only.
    Tree,
    /// A session credential only (the peer is outside every agent tree).
    Credential,
    /// Both, and they agree.
    Both,
}

/// What a start waiting in the delegates' queue reports (see
/// [`RequestCtx::queue`]). Called on the waiting task, never under a lock.
pub trait AdmissionWatch: Send + Sync {
    /// The start is waiting for a live session; `ticket` is its place in
    /// line (see `SessionManager::live_queue_position`).
    fn queued(&self, ticket: u64);
    /// It got its live session (called only after `queued`).
    fn admitted(&self);
}

/// A start that waits in the delegates' queue for a live session (see
/// [`RequestCtx::queue`]).
#[derive(Clone)]
pub struct AdmissionQueue(pub Arc<dyn AdmissionWatch>);

impl std::fmt::Debug for AdmissionQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdmissionQueue")
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionId;
    use fleet_core::source::{MessageSource, SentSource};
    use fleet_protocol::handshake::ClientKind;

    use super::{Caller, Evidence, RemoteCaller, RequestCtx, SessionCaller};

    // A label with a line break and a bidi control, which the person keeps
    // cleaned and every other caller loses.
    const LABEL: &str = "board\nbot\u{202e}";

    fn source(caller: Caller, kind: ClientKind) -> Option<SentSource> {
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller;
        ctx.client.kind = kind;
        ctx.sent_source(Some(LABEL))
    }

    fn session(id: Option<SessionId>) -> Caller {
        Caller::Session(SessionCaller {
            session: id,
            harness: None,
            evidence: Evidence::Tree,
        })
    }

    const KINDS: [ClientKind; 6] = [
        ClientKind::Gui,
        ClientKind::Cli,
        ClientKind::McpStdio,
        ClientKind::McpHttp,
        ClientKind::Remote,
        ClientKind::Other,
    ];

    #[test]
    fn a_gui_claim_is_the_person_only() {
        let id = SessionId::new();
        let of = |s| Some(SentSource::of(s));
        assert_eq!(
            source(session(Some(id)), ClientKind::Gui),
            of(MessageSource::Agent { from: Some(id) })
        );
        assert_eq!(
            source(session(None), ClientKind::Gui),
            of(MessageSource::Agent { from: None })
        );
        assert_eq!(
            source(session(None), ClientKind::Cli),
            of(MessageSource::Agent { from: None })
        );
        assert_eq!(
            source(session(Some(id)), ClientKind::Cli),
            of(MessageSource::Cli { session: Some(id) })
        );
        assert_eq!(
            source(session(Some(id)), ClientKind::McpHttp),
            of(MessageSource::Mcp { session: Some(id) })
        );
        for kind in [ClientKind::Gui, ClientKind::Cli, ClientKind::McpStdio] {
            assert_eq!(
                source(
                    Caller::Unverified {
                        conflicting_session_evidence: false
                    },
                    kind
                ),
                of(MessageSource::Unknown)
            );
        }
        assert_eq!(
            source(
                Caller::Remote(RemoteCaller { controller: None }),
                ClientKind::Gui
            ),
            of(MessageSource::Remote)
        );
        assert_eq!(source(Caller::Internal, ClientKind::Gui), None);

        let person = |want| SentSource {
            source: want,
            label: Some("board bot".into()),
        };
        assert_eq!(
            source(Caller::Person, ClientKind::Gui),
            Some(person(MessageSource::Gui))
        );
        assert_eq!(
            source(Caller::Person, ClientKind::Cli),
            Some(person(MessageSource::Cli { session: None }))
        );
        assert_eq!(
            source(Caller::Person, ClientKind::McpStdio),
            Some(person(MessageSource::Mcp { session: None }))
        );
        assert_eq!(
            source(Caller::Person, ClientKind::Other),
            Some(person(MessageSource::Unknown))
        );

        // No caller except the person is ever `gui` or keeps a label.
        let others = [
            session(Some(id)),
            session(None),
            Caller::Unverified {
                conflicting_session_evidence: false,
            },
            Caller::Remote(RemoteCaller { controller: None }),
        ];
        for caller in others {
            for kind in KINDS {
                let got = source(caller.clone(), kind).expect("a client caller has a source");
                assert_ne!(got.source, MessageSource::Gui, "{caller:?} {kind:?}");
                assert_eq!(got.label, None, "{caller:?} {kind:?}");
            }
        }
    }
}
