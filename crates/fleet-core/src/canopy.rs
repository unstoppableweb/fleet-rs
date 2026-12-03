//! The Canopy cloud account fleetd signs in to. Public account facts and
//! a redacted, single-use web handoff. The API key is never sent on fleet's wire.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{CanopySignInId, Timestamp};

/// Canopy's production web origin. Only this origin is branded
/// "Unstoppable Code"; fleet names any other origin when it signs in.
pub const PRODUCTION_ORIGIN: &str = "https://app.unstoppable.ai";

/// A single-use URL that opens Canopy web with the signed-in account.
///
/// The URL is a bearer-equivalent credential. Its serialized value is sent
/// only to the requesting client; debug output always redacts it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyWebLink {
    /// The single-use Canopy web URL.
    pub url: String,
}

impl fmt::Debug for CanopyWebLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CanopyWebLink")
            .field("url", &"<redacted>")
            .finish()
    }
}

/// The account as `get_canopy_account` reports it, from memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyAccount {
    /// The configured web origin (`[canopy] origin`).
    pub origin: String,
    /// Where the sign-in stands.
    pub state: CanopyAccountState,
    /// The latest committed account change during this daemon run.
    ///
    /// This record lives only in memory. A client should take the first value
    /// it sees after connecting as its baseline and toast only later increases
    /// in `seq`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_change: Option<CanopyAccountChange>,
}

/// The latest committed sign-in, replacement, or sign-out during one daemon run.
///
/// `seq` starts at 1 and increases by one for each committed change in that
/// run. The record lives only in memory, so a client should treat the first
/// value it sees after connecting as its baseline and toast only later
/// increases in `seq`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyAccountChange {
    /// The one-based sequence number for this daemon run.
    pub seq: u64,
    /// What committed account change occurred.
    pub kind: CanopyChangeKind,
    /// The resulting signed-in account, absent after sign-out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<CanopyIdentity>,
    /// The signed-in account that was replaced or signed out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<CanopyIdentity>,
    /// When the change committed.
    pub at: Timestamp,
}

/// The kind of committed Canopy account change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanopyChangeKind {
    /// A sign-in committed when no account was signed in.
    SignedIn,
    /// A sign-in committed while another account, including the same identity,
    /// was already signed in.
    Replaced,
    /// An account was signed out, explicitly or after its key was refused and
    /// marked expired by the daemon.
    SignedOut,
    /// A kind introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// A public identity used to describe a committed account change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyIdentity {
    /// The account's email address.
    pub email: String,
    /// The personal organization's display name, else the first organization's
    /// display name, when the account has an organization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
}

/// Sign-in state for the configured origin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CanopyAccountState {
    /// No usable sign-in.
    SignedOut {
        /// Why, when it is not simply "never signed in" or "signed out".
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<CanopySignOutReason>,
    },
    /// A sign-in attempt is waiting for the browser.
    SigningIn {
        /// The attempt in flight.
        attempt: CanopySignInId,
        /// When it expires.
        expires_at: Timestamp,
    },
    /// Signed in.
    SignedIn(Box<CanopySignedIn>),
    /// A state introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// Why the account is signed out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanopySignOutReason {
    /// The OS keychain that seals the key is unavailable, locked or refused
    /// access, so a stored sign-in can be neither read nor stored.
    StorageUnavailable,
    /// A reason introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// A committed sign-in: public facts from the token answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopySignedIn {
    /// The person signed in.
    pub account: CanopyUser,
    /// The server's id of the key fleet holds (`userApiKey.id`).
    pub key_id: String,
    /// The key's name as the web lists it, "Fleet (<host>)".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_name: Option<String>,
    /// The account's organizations.
    #[serde(default)]
    pub organizations: Vec<CanopyOrganization>,
    /// The id of the account's personal organization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub personal_organization: Option<String>,
    /// The account's teams.
    #[serde(default)]
    pub teams: Vec<CanopyTeam>,
    /// Server capability names, kept as sent.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Billing and feature entitlements; `None` until an account refresh.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entitlements: Option<CanopyEntitlements>,
    /// The organizations' telemetry and usage-data policies (D5).
    #[serde(default)]
    pub telemetry: CanopyTelemetry,
    /// When the sign-in was committed.
    pub signed_in_at: Timestamp,
    /// The server rejected the key; the person must sign in again (D3).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expired: bool,
}

impl From<&CanopySignedIn> for CanopyIdentity {
    fn from(signed_in: &CanopySignedIn) -> Self {
        let personal = signed_in.personal_organization.as_deref();
        let organization = signed_in
            .organizations
            .iter()
            .find(|organization| Some(organization.id.as_str()) == personal)
            .or_else(|| signed_in.organizations.first())
            .map(|organization| organization.name.clone());
        Self {
            email: signed_in.account.email.clone(),
            organization,
        }
    }
}

/// Canopy billing and feature entitlements for a signed-in account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyEntitlements {
    /// Whether data-sync control is available.
    #[serde(default)]
    pub data_sync_control: bool,
    /// The billing capability, NOT the Remote Control gate (the account's
    /// `portal-v1` capability is).
    #[serde(default)]
    pub remote_control: bool,
    /// The account's plan, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<CanopyPlan>,
    /// The account's trial, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial: Option<CanopyTrial>,
}

/// A Canopy billing plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyPlan {
    /// The plan's stable key.
    pub key: String,
    /// The plan's display name.
    pub display_name: String,
}

/// A Canopy trial.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyTrial {
    /// Whether the trial is active.
    pub active: bool,
    /// When the trial ends.
    pub ends_at: String,
}

/// The signed-in person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyUser {
    /// Canopy's account id.
    pub id: String,
    /// Display name.
    #[serde(default)]
    pub name: String,
    /// Email address.
    #[serde(default)]
    pub email: String,
    /// The account's role.
    #[serde(default)]
    pub role: CanopyRole,
}

/// An account role. Canopy sends these upper-case; `fleet-canopy` maps them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanopyRole {
    /// Read-only member.
    Viewer,
    /// Developer.
    Developer,
    /// Administrator.
    Admin,
    /// A role this build does not know.
    #[default]
    #[serde(other)]
    Unknown,
}

/// An organization the account belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyOrganization {
    /// Canopy's organization id.
    pub id: String,
    /// Display name.
    #[serde(default)]
    pub name: String,
}

/// A team the account belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyTeam {
    /// Canopy's team id.
    pub id: String,
    /// Display name.
    #[serde(default)]
    pub name: String,
    /// The organization the team belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
}

/// The organizations' enforced telemetry and usage-data policies, from the
/// token answer's `enforcedSettings` (Canopy
/// `packages/protocol/src/canopy-server/index.ts:117-229`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyTelemetry {
    /// One entry per organization that enforces something.
    #[serde(default)]
    pub organizations: Vec<CanopyOrgPolicies>,
    /// The member's turn-signal switch. `None` means Canopy's default, on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_signal: Option<bool>,
    /// The member's telemetry-ingest switch (Phase 10b). `None` means the
    /// default, off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest: Option<bool>,
    /// The server said it could not compute telemetry enforcement
    /// (`telemetryEnforcementUnavailable`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enforcement_unavailable: bool,
}

impl CanopyTelemetry {
    /// Whether any organization prohibits the `metadata` ingest scope. A
    /// policy that could not be read, or a server that could not compute
    /// enforcement, counts as prohibiting (fail-closed, as the turn signal).
    #[must_use]
    pub fn ingest_prohibited(&self) -> bool {
        self.enforcement_unavailable
            || self.organizations.iter().any(|org| {
                org.unreadable
                    || org
                        .telemetry_sync
                        .and_then(|policy| policy.prohibited_scopes)
                        .is_some_and(|scopes| scopes.metadata)
            })
    }

    /// Whether any organization requires the `metadata` ingest scope. Shown,
    /// never acted on: fleet does not turn ingest on for the member (O5).
    #[must_use]
    pub fn ingest_required(&self) -> bool {
        self.organizations.iter().any(|org| {
            org.telemetry_sync
                .is_some_and(|policy| policy.scopes.metadata)
        })
    }

    /// Whether any organization prohibits the turn signal. A policy that
    /// could not be read, or a server that could not compute enforcement,
    /// counts as prohibiting (D5, fail-closed).
    #[must_use]
    pub fn turn_signal_prohibited(&self) -> bool {
        self.enforcement_unavailable
            || self.organizations.iter().any(|org| {
                org.unreadable
                    || org
                        .usage_data
                        .is_some_and(|policy| policy.active_use_signal)
            })
    }
}

/// One organization's enforced policies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyOrgPolicies {
    /// Canopy's organization id (`organizationId`).
    pub organization: String,
    /// Display name (`organizationName`).
    #[serde(default)]
    pub organization_name: String,
    /// The `usage-data` policy, when the organization sets one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_data: Option<CanopyUsageDataPolicy>,
    /// The `telemetry-sync` policy, when the organization sets one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_sync: Option<CanopyTelemetrySyncPolicy>,
    /// Other policy kinds, by name only (`model-policy`, `model-gateway`,
    /// and kinds newer than this build).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub other_kinds: Vec<String>,
    /// A policy entry could not be read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unreadable: bool,
}

/// The flows of a `usage-data` policy fleet acts on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyUsageDataPolicy {
    /// `prohibited.activeUseSignal`: the turn signal is prohibited.
    #[serde(default)]
    pub active_use_signal: bool,
}

/// A `telemetry-sync` policy (telemetry ingest, Phase 10b).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyTelemetrySyncPolicy {
    /// Scopes the organization requires.
    #[serde(default)]
    pub scopes: CanopyTelemetryScopes,
    /// Scopes the organization prohibits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prohibited_scopes: Option<CanopyTelemetryScopes>,
}

/// Telemetry scope flags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyTelemetryScopes {
    /// Transcripts.
    #[serde(default)]
    pub transcripts: bool,
    /// Plans.
    #[serde(default)]
    pub plans: bool,
    /// Metadata.
    #[serde(default)]
    pub metadata: bool,
    /// Summaries; absent from older servers' policies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summaries: Option<bool>,
}

/// What a client needs to open Canopy's consent page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopySignInStarted {
    /// Attempt identity.
    pub attempt: CanopySignInId,
    /// Canopy's consent page; opened by the client only.
    pub authorize_url: String,
    /// The exact loopback redirect URI.
    pub redirect_uri: String,
    /// Attempt deadline.
    pub expires_at: Timestamp,
}

/// Outcome of a Canopy sign-in. Never carries a server body or the key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CanopySignInResult {
    /// The key was committed to the vault.
    SignedIn {
        /// The account as it now stands.
        account: Box<CanopyAccount>,
        /// The revoke of the key this sign-in replaced, when there was one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cleanup: Option<CanopyKeyCleanup>,
    },
    /// The person denied access.
    Denied,
    /// The callback's state did not match.
    StateMismatch,
    /// The ten-minute deadline elapsed.
    Expired,
    /// The client cancelled this attempt.
    Cancelled,
    /// A later attempt replaced this one.
    Replaced,
    /// The code exchange failed.
    ExchangeFailed {
        /// HTTP status, when the server answered.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
        /// The revoke of a key Canopy issued in an answer fleet refused.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cleanup: Option<CanopyKeyCleanup>,
    },
    /// The OS keychain refused, so the key could not be stored (and was
    /// revoked).
    StorageUnavailable {
        /// The revoke of the key fleet could not keep.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cleanup: Option<CanopyKeyCleanup>,
    },
    /// Storing the sign-in failed for another reason (and the key was
    /// revoked).
    StorageFailed {
        /// The revoke of the key fleet could not keep.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cleanup: Option<CanopyKeyCleanup>,
    },
    /// An outcome introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// How the revoke of the keys a sign-in discarded went. When `revoked` is
/// false a key may still be live, and the person revokes `key_name` on the web.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopyKeyCleanup {
    /// Whether Canopy accepted every revoke.
    pub revoked: bool,
    /// Why a revoke failed: a value-free category, never a body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The name Canopy web lists the keys under, "Fleet (<host>)".
    #[serde(default)]
    pub key_name: String,
    /// The public ids (`userApiKey.id`) of the keys that may still be live.
    /// Every fleet key on a host has the same name, so the id tells them apart.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unrevoked_key_ids: Vec<String>,
}

/// Options of `canopy_sign_out`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopySignOutOptions {
    /// Sign out even when the OS keychain is locked, so the stored key can be
    /// neither read nor revoked by fleet. The person then revokes it on the web.
    #[serde(default)]
    pub force: bool,
}

/// Outcome of `canopy_sign_out`. The local sign-out always completes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanopySignedOut {
    /// Whether Canopy accepted the revoke.
    pub revoked: bool,
    /// Why the revoke failed: a value-free category, never a body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unreadable_or_prohibiting_policy_stops_the_turn_signal() {
        let org = |usage_data, unreadable| CanopyOrgPolicies {
            organization: "org_1".into(),
            organization_name: "Example Org".into(),
            usage_data,
            telemetry_sync: None,
            other_kinds: Vec::new(),
            unreadable,
        };
        let telemetry = |orgs| CanopyTelemetry {
            organizations: orgs,
            turn_signal: None,
            ingest: None,
            enforcement_unavailable: false,
        };
        assert!(!telemetry(vec![]).turn_signal_prohibited());
        assert!(
            !telemetry(vec![org(Some(CanopyUsageDataPolicy::default()), false)])
                .turn_signal_prohibited()
        );
        assert!(
            telemetry(vec![org(
                Some(CanopyUsageDataPolicy {
                    active_use_signal: true
                }),
                false
            )])
            .turn_signal_prohibited()
        );
        assert!(telemetry(vec![org(None, true)]).turn_signal_prohibited());
        let unavailable = |orgs| CanopyTelemetry {
            organizations: orgs,
            turn_signal: None,
            ingest: None,
            enforcement_unavailable: true,
        };
        assert!(unavailable(vec![]).turn_signal_prohibited());
        assert!(
            unavailable(vec![org(Some(CanopyUsageDataPolicy::default()), false)])
                .turn_signal_prohibited()
        );
    }

    #[test]
    fn unknown_states_and_outcomes_decode() {
        let state: CanopyAccountState =
            serde_json::from_str(r#"{"kind":"from_the_future"}"#).unwrap();
        assert_eq!(state, CanopyAccountState::Unknown);
        let result: CanopySignInResult = serde_json::from_str(r#"{"kind":"new"}"#).unwrap();
        assert_eq!(result, CanopySignInResult::Unknown);
        let role: CanopyRole = serde_json::from_str(r#""owner""#).unwrap();
        assert_eq!(role, CanopyRole::Unknown);
    }

    #[test]
    fn signed_in_without_entitlements_still_decodes() {
        let account: CanopySignedIn = serde_json::from_str(
            r#"{"account":{"id":"acct_1"},"key_id":"key_1","signed_in_at":1}"#,
        )
        .unwrap();

        assert_eq!(account.entitlements, None);
    }

    #[test]
    fn signed_in_with_entitlements_round_trips_in_json_and_msgpack() {
        let account = CanopySignedIn {
            account: CanopyUser {
                id: "acct_1".into(),
                name: "Example User".into(),
                email: "user@example.com".into(),
                role: CanopyRole::Developer,
            },
            key_id: "key_1".into(),
            key_name: None,
            organizations: Vec::new(),
            personal_organization: None,
            teams: Vec::new(),
            capabilities: Vec::new(),
            telemetry: CanopyTelemetry::default(),
            signed_in_at: Timestamp(1),
            expired: false,
            entitlements: Some(CanopyEntitlements {
                data_sync_control: true,
                remote_control: false,
                plan: Some(CanopyPlan {
                    key: "pro".into(),
                    display_name: "Pro".into(),
                }),
                trial: Some(CanopyTrial {
                    active: true,
                    ends_at: "2026-12-01T00:00:00Z".into(),
                }),
            }),
        };

        let json = serde_json::to_string(&account).unwrap();
        assert_eq!(
            serde_json::from_str::<CanopySignedIn>(&json).unwrap(),
            account
        );

        let msgpack = rmp_serde::to_vec_named(&account).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<CanopySignedIn>(&msgpack).unwrap(),
            account
        );
    }
}
