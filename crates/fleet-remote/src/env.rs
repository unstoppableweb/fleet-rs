//! What the host asks of the daemon. `fleetd` implements [`HostEnv`] as an
//! adapter over `fleet-daemon::canopy::remote`; tests use a fake.
//!
//! The data types are `fleet_core::remote`'s host contract, so the adapter is
//! a pass-through. Every method that changes who can reach this host decides
//! atomically in the daemon (pin, admit, revoke): the host never caches a
//! decision across an `await`.

use std::{future::Future, pin::Pin, sync::Arc};

use fleet_core::{
    Timestamp,
    remote::{
        AdmitRefusal, LeaseEnd, MessagingChannel, MintFailure, PairingOutcome, PairingRequest,
        PinRecord, RemoteKind, RemoteState,
    },
};
use fleet_relay::Identity;
use tokio::sync::watch;
use zeroize::Zeroizing;

pub use crate::projection::slack_page;
pub type SlackAccess = Arc<dyn Fn() -> bool + Send + Sync>;
pub type SlackReply = (fleet_relay::codec::Value, SlackAccess);

/// A relay token minted for one connection attempt. The token is zeroized on
/// drop and never logged.
pub struct MintedToken {
    /// The opaque credential.
    pub token: Zeroizing<String>,
    /// The relay URL that comes with it.
    pub relay_url: String,
    /// When Canopy says it expires.
    pub expires_at: Timestamp,
}

impl std::fmt::Debug for MintedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MintedToken")
            .field("token", &"[redacted]")
            .field("relay_url", &"[redacted]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// TLS trust and address policy for the relay socket.
#[derive(Debug, Clone)]
pub struct RelayTrust {
    /// Root store and provider (`fleet-oauth`'s rustls config).
    pub tls: Arc<rustls::ClientConfig>,
    /// The Canopy origin is loopback (development and tests), so a loopback
    /// relay is allowed too.
    pub allow_loopback: bool,
}

/// One admitted control session, registered in the daemon's live-session
/// registry. Dropping it deregisters the session.
pub trait Lease: Send + Sync + 'static {
    /// The opaque session id `disconnect_remote_session` takes.
    fn id(&self) -> &str;
    fn pin_current(&self) -> bool;
    /// Resolves when the daemon ends this session, with the reason. Never
    /// resolves while the session may continue.
    fn ended(&self) -> Pin<Box<dyn Future<Output = LeaseEnd> + Send + '_>>;
    /// The reason, once the daemon has ended this session; `None` while it
    /// may continue. Does not wait: the writer checks it before each send.
    fn end(&self) -> Option<LeaseEnd>;
}

/// The daemon's remote-control state, as the host sees it.
pub trait HostEnv: Send + Sync + 'static {
    fn read_slack(
        &self,
        _owner: &str,
        _chat: &str,
        _query: fleet_core::remote::SlackRead<'_>,
        _open: impl Fn() -> bool + Send + Sync,
    ) -> impl Future<Output = Result<SlackReply, &'static str>> + Send {
        std::future::ready(Err("This computer isn't listening for Slack mentions yet."))
    }

    fn deliver_slack(
        &self,
        _owner: &str,
        _id: &str,
        _command: &fleet_relay::codec::Value,
        _active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> impl Future<Output = Result<fleet_relay::codec::Value, &'static str>> + Send {
        std::future::ready(Err("This computer isn't listening for Slack mentions yet."))
    }

    /// The relay identity (loaded from the sealed vault by the daemon).
    fn identity(&self) -> Arc<Identity>;

    /// The device name, following renames (`device.update` on change).
    fn name(&self) -> watch::Receiver<String>;

    /// The stable install id answered to `remote-control:install-id`.
    fn install_id(&self) -> String;

    /// TLS trust and the loopback rule for the relay socket.
    fn relay_trust(&self) -> RelayTrust;

    /// Mints a fresh relay token (`POST /api/v1/device-relay/token`) for one
    /// connection attempt.
    fn mint_token(&self) -> impl Future<Output = Result<MintedToken, MintFailure>> + Send;

    /// Whether the master and channel switches are on and the channel has a worktree.
    fn messaging_active(&self, channel: MessagingChannel) -> bool;

    /// The pin for `device_id`, or `None` when it is not paired or is being
    /// removed. Used by the handshake authorizer; admission re-checks.
    fn pinned(&self, device_id: &str) -> Option<PinRecord>;

    /// The pin whose long-term key is `public_key` (43 base64url
    /// characters), or `None` when none is paired or it is being removed.
    /// A hosted delegation names its root by key only.
    fn pinned_by_key(&self, public_key: &str) -> Option<PinRecord>;

    /// Shows a code pairing request to the person and waits for the outcome.
    /// On approval the daemon saves the pin before resolving `Approved`, in
    /// two steps: a staged save (dropped at the next start), then a final save
    /// only if Remote Control is still enabled for the same run, the request
    /// is still open and the device was not removed meanwhile.
    ///
    /// **The final check is the order point** (the same rule as revocation,
    /// see `outbound`). A pairing that passes it wins and resolves
    /// `Approved`; nothing undoes its final save. A disable or a sign-out
    /// that starts during that save takes effect right after it, so no
    /// session is admitted for any pin while Remote Control is off or signed
    /// out. A removal of the device that starts during that save also lets the
    /// approval win: it resolves `Approved`, the pin never enters memory, and
    /// the removal's own save then removes the pin. A removal before the
    /// final check resolves `Cancelled`. The person's answer and this outcome
    /// always agree. Named limit: if the removal's save fails and fleetd
    /// restarts while storage still fails, the pin comes back; until the save
    /// succeeds the state shows `removal_not_saved`. Dropping the future
    /// withdraws the request.
    fn request_pairing(
        &self,
        request: PairingRequest,
    ) -> impl Future<Output = PairingOutcome> + Send;

    /// Pairs by link proof: `proof` must be `HMAC-SHA256(window secret,
    /// proof label ‖ transcript)` for the pairing window open now. The
    /// daemon checks it in constant time, spends the window's secret before
    /// it saves the pin, and answers `Approved` only once the pin is saved
    /// for the same run, with no removal of the device meanwhile. An invalid,
    /// expired or spent proof answers `Declined` without asking anyone and
    /// without a pending request. The pin is saved in the same two steps as
    /// [`HostEnv::request_pairing`]. Dropping the future withdraws it; a save
    /// already started still spends the secret.
    fn pair_by_proof(
        &self,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
    ) -> impl Future<Output = PairingOutcome> + Send;

    /// A connector for the host's own daemon connections. It proves this
    /// run's remote secret (`Auth.remote`) and never starts a daemon. The
    /// connection is a remote caller: it may call only the daemon's remote
    /// read list (`policy::REMOTE_READS`), and it is refused every
    /// person-only method and every change not in `REMOTE_CHANGES`.
    fn daemon(&self) -> fleet_client::Connector;

    /// Admits a control session after the handshake: the device must be
    /// pinned with exactly this key and kind, not being removed, and Remote
    /// Control enabled for this run. Atomic with the live-session registry,
    /// so a removal that ran after the handshake's authorization still wins.
    fn admit(
        &self,
        device_id: &str,
        public_key: &str,
        kind: RemoteKind,
    ) -> Result<Box<dyn Lease>, AdmitRefusal>;

    /// Removes the pairing of the device behind `lease` (`pair.revoke`).
    /// The daemon marks the device removed in memory first, ends its other
    /// sessions with [`LeaseEnd::Revoked`], then persists. `lease` itself is
    /// not ended by this call: the host answers `{revoked: true}` first, then
    /// closes it. Removal stays in effect for this run even if saving fails.
    /// A snapshot that the relay admitted before the removal can still go out
    /// (the order point is the admission check; see `outbound`'s docs).
    fn revoke(&self, lease: &dyn Lease) -> impl Future<Output = Result<(), RevokeFailed>> + Send;

    /// Reports where the host stands, for `get_remote_control`.
    fn report_state(&self, state: RemoteState);
}

/// `pair.revoke` could not be saved. The device is still refused for this
/// run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the removal could not be saved")]
pub struct RevokeFailed;
