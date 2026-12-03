//! The demo's managed MCP servers: a few fake servers, one in each status, so
//! the demo app and the headless renders have something to show, and
//! [`DemoMcp`], the demo daemon's catalog behind the MCP commands. Nothing
//! here holds or prints a secret value; a stored slot is only the marker (a
//! value sent to the demo is dropped unread).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::endpoint::SecretRef;
use fleet_core::mcp_servers::{
    CallbackHost, McpAuth, McpAuthState, McpCallback, McpSecretSlotId, McpServerConfig,
    McpServerEntry, McpServerName, McpServerSource, McpServerStatus, McpServerTransport,
    McpServerUsage, McpSignInResult, McpSignInStarted, McpSignOutResult, SecretSlot, SignOutReason,
};
use fleet_core::{McpSignInId, Timestamp};
use parking_lot::Mutex;
use tokio::task::AbortHandle;

use super::{Command, Mailbox, Update};
use crate::model::{McpDone, McpSave, SignInUpdate};

/// One hour, in milliseconds.
const HOUR_MS: i64 = 3_600_000;

fn entry(
    name: &str,
    description: &str,
    transport: McpServerTransport,
    auth: McpAuth,
    auth_state: McpAuthState,
    source: McpServerSource,
    revision: u64,
) -> McpServerEntry {
    let now = Timestamp::now().0;
    let mut entry = McpServerEntry {
        config: McpServerConfig {
            name: McpServerName::new(name).unwrap_or_else(|_| unreachable!("a fixed slug")),
            description: Some(description.to_owned()),
            transport,
            auth,
            source,
        },
        revision,
        created_at: Timestamp(now - 30 * 24 * HOUR_MS),
        updated_at: Timestamp(now - 2 * HOUR_MS),
        auth_state,
        status: McpServerStatus::Ready,
    };
    entry.derive_status();
    entry
}

fn oauth(scopes: &[&str], callback: Option<McpCallback>) -> McpAuth {
    McpAuth::OAuth {
        scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
        client_id: callback
            .as_ref()
            .map(|_| "1234567890.0987654321".to_owned()),
        client_secret: SecretSlot::Unset,
        callback,
    }
}

/// The demo catalog, in name order: `filesystem` (stdio, ready), `github`
/// (bearer, stored, ready), `linear` (OAuth, signed in), `sentry` (OAuth,
/// refresh failing), `slack` (OAuth with a fixed callback, needs sign-in),
/// `stripe` (an import with an unfilled header: needs a value).
#[must_use]
pub fn demo_mcp_servers() -> Vec<McpServerEntry> {
    let now = Timestamp::now().0;
    vec![
        entry(
            "filesystem",
            "Read and write files under ~/work",
            McpServerTransport::Stdio {
                command: "npx".into(),
                args: vec![
                    "-y".into(),
                    "@modelcontextprotocol/server-filesystem".into(),
                    "/Users/example/work".into(),
                ],
                env: vec![(
                    "LOG_LEVEL".into(),
                    SecretSlot::Ref(SecretRef("env:FS_LOG_LEVEL".into())),
                )],
            },
            McpAuth::None,
            McpAuthState::None,
            McpServerSource::User,
            3,
        ),
        entry(
            "github",
            "GitHub's hosted MCP server",
            McpServerTransport::Http {
                url: "https://api.githubcopilot.com/mcp/".into(),
                headers: Vec::new(),
            },
            McpAuth::Bearer {
                secret: SecretSlot::Stored,
            },
            McpAuthState::None,
            McpServerSource::User,
            7,
        ),
        entry(
            "linear",
            "Issues and projects",
            McpServerTransport::Http {
                url: "https://mcp.linear.app/mcp".into(),
                headers: Vec::new(),
            },
            oauth(&["read", "write"], None),
            McpAuthState::SignedIn {
                expires_at: Some(Timestamp(now + HOUR_MS)),
                scopes: vec!["read".into(), "write".into()],
            },
            McpServerSource::User,
            4,
        ),
        entry(
            "sentry",
            "Errors and performance",
            McpServerTransport::Http {
                url: "https://mcp.sentry.dev/mcp".into(),
                headers: Vec::new(),
            },
            oauth(&[], None),
            McpAuthState::RefreshFailing {
                since: Timestamp(now - 20 * 60_000),
                retry_at: Timestamp(now + 5 * 60_000),
            },
            McpServerSource::User,
            2,
        ),
        entry(
            "slack",
            "Channels and messages",
            McpServerTransport::Http {
                url: "https://mcp.slack.com/mcp".into(),
                headers: Vec::new(),
            },
            oauth(
                &["channels:history", "chat:write"],
                Some(McpCallback {
                    host: CallbackHost::Localhost,
                    port: 3118,
                    path: "/callback".into(),
                }),
            ),
            McpAuthState::SignedOut { reason: None },
            McpServerSource::Import {
                tool: "canopy".into(),
                item: "slack".into(),
            },
            1,
        ),
        entry(
            "stripe",
            "Payments (imported from Canopy)",
            McpServerTransport::Http {
                url: "https://mcp.stripe.com".into(),
                headers: vec![("Stripe-Account".into(), SecretSlot::Unset)],
            },
            McpAuth::Bearer {
                secret: SecretSlot::Unset,
            },
            McpAuthState::None,
            McpServerSource::Import {
                tool: "canopy".into(),
                item: "stripe".into(),
            },
            1,
        ),
    ]
}

/// How long the demo's browser takes to sign in.
const SIGN_IN_TAKES: Duration = Duration::from_secs(3);
/// How long a sign-in attempt stays open (the daemon's deadline).
const SIGN_IN_EXPIRES_MS: i64 = 10 * 60_000;

/// The demo daemon's managed MCP servers. The catalog is shared with the
/// timers that finish a demo sign-in; the demo loop owns the rest.
#[derive(Debug)]
pub(super) struct DemoMcp {
    servers: Arc<Mutex<Vec<McpServerEntry>>>,
    /// Sign-ins in flight: the command's id and the timer.
    attempts: HashMap<McpSignInId, (u64, AbortHandle)>,
}

impl DemoMcp {
    pub(super) fn new() -> Self {
        Self {
            servers: Arc::new(Mutex::new(demo_mcp_servers())),
            attempts: HashMap::new(),
        }
    }

    /// Answers one MCP command (any other command is ignored). The list is
    /// pushed before a change's answer, as a daemon's catalog event would.
    pub(super) fn handle(&mut self, command: Command, mailbox: &Arc<Mailbox>) {
        match command {
            Command::ListMcpServers => {}
            Command::SaveMcpServer { id, save } => {
                let result = put(&mut self.servers.lock(), *save);
                answer(mailbox, &self.servers, id, result);
                return;
            }
            Command::RemoveMcpServer { id, server } => {
                let mut servers = self.servers.lock();
                let result = match position(&servers, &server) {
                    Ok(at) => {
                        servers.remove(at);
                        Ok(McpDone::Removed(server))
                    }
                    Err(e) => Err(e),
                };
                drop(servers);
                answer(mailbox, &self.servers, id, result);
                return;
            }
            Command::McpSignOut { id, server } => {
                let result = with_oauth(&mut self.servers.lock(), &server, |entry| {
                    entry.auth_state = McpAuthState::SignedOut {
                        reason: Some(SignOutReason::Revoked),
                    };
                    McpDone::SignedOut(Box::new(McpSignOutResult {
                        entry: entry.clone(),
                        revoked: true,
                    }))
                });
                answer(mailbox, &self.servers, id, result);
                return;
            }
            Command::StartMcpSignIn { id, server } => self.start_sign_in(id, server, mailbox),
            Command::CancelMcpSignIn(attempt) => {
                let Some((id, timer)) = self.attempts.remove(&attempt) else {
                    return;
                };
                if timer.is_finished() {
                    return;
                }
                // An abandoned attempt leaves the server as it was.
                timer.abort();
                mailbox.push(Update::McpSignIn {
                    id,
                    update: SignInUpdate::Finished(McpSignInResult::Cancelled),
                });
            }
            Command::LoadMcpUsage(server) => {
                let known = position(&self.servers.lock(), &server).is_ok();
                let result = if known {
                    Ok(McpServerUsage {
                        project_defaults: Vec::new(),
                        sessions: Vec::new(),
                        session_total: 2,
                        live_sessions: 1,
                    })
                } else {
                    Err(format!("No MCP server is named {server}."))
                };
                mailbox.push(Update::McpUsage { server, result });
                return;
            }
            _ => return,
        }
        mailbox.push(Update::McpServers(Ok(self.servers.lock().clone())));
    }

    /// Answers `Started` with a fake authorize page, then, after
    /// [`SIGN_IN_TAKES`] (a timer: the demo loop never waits), signs in.
    fn start_sign_in(&mut self, id: u64, server: McpServerName, mailbox: &Arc<Mailbox>) {
        self.attempts.retain(|_, (_, timer)| !timer.is_finished());
        let checked = with_oauth(&mut self.servers.lock(), &server, |_| ());
        if let Err(words) = checked {
            mailbox.push(Update::McpSignIn {
                id,
                update: SignInUpdate::Failed(words),
            });
            return;
        }
        let attempt = McpSignInId::new();
        mailbox.push(Update::McpSignIn {
            id,
            update: SignInUpdate::Started(Box::new(McpSignInStarted {
                attempt,
                authorize_url: format!(
                    "https://auth.example.com/authorize?client_id=fleet-demo&state={attempt}"
                ),
                redirect_uri: "http://127.0.0.1:53682/callback".to_owned(),
                expires_at: Timestamp(Timestamp::now().0 + SIGN_IN_EXPIRES_MS),
            })),
        });
        let servers = Arc::clone(&self.servers);
        let mailbox = Arc::clone(mailbox);
        let timer = tokio::spawn(async move {
            tokio::time::sleep(SIGN_IN_TAKES).await;
            let signed_in = with_oauth(&mut servers.lock(), &server, |entry| {
                let McpAuth::OAuth { scopes, .. } = &entry.config.auth else {
                    unreachable!("checked by with_oauth")
                };
                entry.auth_state = McpAuthState::SignedIn {
                    expires_at: Some(Timestamp(Timestamp::now().0 + HOUR_MS)),
                    scopes: scopes.clone(),
                };
                // Derived now so the answer carries the signed-in status too.
                entry.derive_status();
                entry.clone()
            });
            // The server may have been removed or changed meanwhile.
            let result = signed_in.map_or(McpSignInResult::ServerChanged, |entry| {
                McpSignInResult::SignedIn {
                    entry: Box::new(entry),
                }
            });
            mailbox.push(Update::McpServers(Ok(servers.lock().clone())));
            mailbox.push(Update::McpSignIn {
                id,
                update: SignInUpdate::Finished(result),
            });
        });
        self.attempts.insert(attempt, (id, timer.abort_handle()));
    }
}

/// Pushes the list after a change, then the change's answer.
fn answer(
    mailbox: &Mailbox,
    servers: &Mutex<Vec<McpServerEntry>>,
    id: u64,
    result: Result<McpDone, String>,
) {
    if result.is_ok() {
        mailbox.push(Update::McpServers(Ok(servers.lock().clone())));
    }
    mailbox.push(Update::McpDone { id, result });
}

fn position(servers: &[McpServerEntry], name: &McpServerName) -> Result<usize, String> {
    servers
        .iter()
        .position(|e| &e.config.name == name)
        .ok_or_else(|| format!("No MCP server is named {name}; list the servers again."))
}

/// Runs `change` on the OAuth server `name`, then re-derives its status.
fn with_oauth<T>(
    servers: &mut [McpServerEntry],
    name: &McpServerName,
    change: impl FnOnce(&mut McpServerEntry) -> T,
) -> Result<T, String> {
    let entry = &mut servers[position(servers, name)?];
    if !matches!(entry.config.auth, McpAuth::OAuth { .. }) {
        return Err(format!("{name} does not sign in with OAuth."));
    }
    let answer = change(entry);
    entry.derive_status();
    Ok(answer)
}

/// A demo `put_mcp_server` followed by its `set_mcp_server_secret` calls:
/// the revision checks of the real daemon, then each sent slot becomes
/// stored (its value is dropped unread).
fn put(servers: &mut Vec<McpServerEntry>, save: McpSave) -> Result<McpDone, String> {
    let McpSave {
        mut config,
        expected_revision,
        secrets,
    } = save;
    config
        .validate_for_write()
        .map_err(|e| format!("The server was not saved: {}.", e.0))?;
    let existing = servers.iter().position(|e| e.config.name == config.name);
    let now = Timestamp::now();
    let (revision, created_at, auth_state) = match (existing, expected_revision) {
        (Some(at), Some(expected)) if servers[at].revision == expected => {
            let old = &servers[at];
            let auth_state = if matches!(config.auth, McpAuth::OAuth { .. }) {
                old.auth_state.clone()
            } else {
                McpAuthState::None
            };
            (expected + 1, old.created_at, auth_state)
        }
        (Some(_), Some(_)) => {
            return Err(format!(
                "{} changed since you opened it; close the form and edit it again.",
                config.name
            ));
        }
        (Some(_), None) => {
            return Err(format!(
                "A server named {} already exists; choose another name.",
                config.name
            ));
        }
        (None, Some(_)) => {
            return Err(format!(
                "{} was removed since you opened it; add it again.",
                config.name
            ));
        }
        (None, None) => {
            let auth_state = if matches!(config.auth, McpAuth::OAuth { .. }) {
                McpAuthState::SignedOut { reason: None }
            } else {
                McpAuthState::None
            };
            (1, now, auth_state)
        }
    };
    let stored = u64::try_from(secrets.len()).unwrap_or(u64::MAX);
    for (slot, _value) in secrets {
        if let Some(slot) = slot_mut(&mut config, &slot) {
            *slot = SecretSlot::Stored;
        }
    }
    let mut entry = McpServerEntry {
        config,
        revision: revision.saturating_add(stored),
        created_at,
        updated_at: now,
        auth_state,
        status: McpServerStatus::Ready,
    };
    entry.derive_status();
    if let Some(at) = existing {
        servers[at] = entry.clone();
    } else {
        let at = servers.partition_point(|e| e.config.name < entry.config.name);
        servers.insert(at, entry.clone());
    }
    Ok(McpDone::Saved(Box::new(entry)))
}

/// The slot `id` names in `config`.
fn slot_mut<'a>(
    config: &'a mut McpServerConfig,
    id: &McpSecretSlotId,
) -> Option<&'a mut SecretSlot> {
    match (id, &mut config.transport, &mut config.auth) {
        (McpSecretSlotId::Env { key }, McpServerTransport::Stdio { env, .. }, _) => {
            env.iter_mut().find(|(k, _)| k == key).map(|(_, s)| s)
        }
        (McpSecretSlotId::Header { name }, McpServerTransport::Http { headers, .. }, _) => headers
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, s)| s),
        (McpSecretSlotId::Bearer, _, McpAuth::Bearer { secret }) => Some(secret),
        (McpSecretSlotId::ClientSecret, _, McpAuth::OAuth { client_secret, .. }) => {
            Some(client_secret)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::model::{McpBadge, mcp_badge};

    use super::*;

    fn named(name: &str) -> McpServerName {
        McpServerName::new(name).unwrap()
    }

    fn get(servers: &[McpServerEntry], name: &str) -> McpServerEntry {
        servers[position(servers, &named(name)).unwrap()].clone()
    }

    #[test]
    fn a_demo_save_checks_the_revision_and_stores_the_sent_slot() {
        let mut servers = demo_mcp_servers();
        let stripe = get(&servers, "stripe");
        assert!(matches!(stripe.status, McpServerStatus::NeedsValue { .. }));
        let save = |revision| McpSave {
            config: stripe.config.clone(),
            expected_revision: revision,
            secrets: vec![
                (
                    McpSecretSlotId::Header {
                        name: "stripe-account".into(),
                    },
                    "acct".into(),
                ),
                (McpSecretSlotId::Bearer, "key".into()),
            ],
        };
        assert!(
            put(&mut servers, save(None))
                .unwrap_err()
                .contains("already exists")
        );
        assert!(
            put(&mut servers, save(Some(0)))
                .unwrap_err()
                .contains("changed")
        );
        let Ok(McpDone::Saved(saved)) = put(&mut servers, save(Some(stripe.revision))) else {
            panic!("saved")
        };
        assert_eq!(saved.status, McpServerStatus::Ready);
        assert_eq!(saved.revision, stripe.revision + 3);
        assert_eq!(get(&servers, "stripe"), *saved);
    }

    #[tokio::test(start_paused = true)]
    async fn a_demo_sign_in_starts_then_signs_in_and_a_cancel_ends_it() {
        let mailbox = Arc::new(Mailbox::new(64));
        let mut mcp = DemoMcp::new();
        let take = |mailbox: &Mailbox| {
            let mut buf = Vec::new();
            mailbox.take(&mut buf);
            buf.into_iter()
                .filter_map(|u| match u {
                    Update::McpSignIn { id, update } => Some((id, update)),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        mcp.handle(
            Command::StartMcpSignIn {
                id: 1,
                server: named("slack"),
            },
            &mailbox,
        );
        let started = take(&mailbox);
        assert!(
            matches!(&started[..], [(1, SignInUpdate::Started(s))] if s.authorize_url.starts_with("https://auth.example.com/authorize?"))
        );
        tokio::time::sleep(SIGN_IN_TAKES * 2).await;
        let finished = take(&mailbox);
        assert!(
            matches!(&finished[..], [(1, SignInUpdate::Finished(McpSignInResult::SignedIn { entry }))] if entry.status == McpServerStatus::Ready),
            "{finished:?}"
        );

        mcp.handle(
            Command::StartMcpSignIn {
                id: 2,
                server: named("linear"),
            },
            &mailbox,
        );
        let [(2, SignInUpdate::Started(started))] = &take(&mailbox)[..] else {
            panic!("started")
        };
        mcp.handle(Command::CancelMcpSignIn(started.attempt), &mailbox);
        tokio::time::sleep(SIGN_IN_TAKES * 2).await;
        let cancelled = take(&mailbox);
        assert!(matches!(
            &cancelled[..],
            [(2, SignInUpdate::Finished(McpSignInResult::Cancelled))]
        ));
    }

    #[test]
    fn the_demo_shows_every_status() {
        let servers = demo_mcp_servers();
        let badges: Vec<McpBadge> = servers.iter().map(|e| mcp_badge(e, false)).collect();
        for wanted in [
            McpBadge::Ready,
            McpBadge::NeedsValue,
            McpBadge::NeedsSignIn,
            McpBadge::RefreshFailing,
        ] {
            assert!(badges.contains(&wanted), "{wanted:?}");
        }
        assert!(
            servers
                .windows(2)
                .all(|w| w[0].config.name < w[1].config.name)
        );
        assert!(
            servers
                .iter()
                .all(|e| e.config.validate_for_write().is_ok())
        );
    }
}
