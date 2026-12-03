//! Settings > Canopy's screenshots and checks: each card in dark and light,
//! the keychain, older-daemon and sign-out states, driven through the real
//! state with fleetd's answers pushed through the mailbox. The account is
//! made up (`demo_canopy_*`); the opener only records.

use anyhow::{Result, anyhow};
use fleet_core::canopy::{
    CanopyAccountState, CanopyKeyCleanup, CanopyOrgPolicies, CanopySignInResult,
    CanopySignInStarted, CanopySignOutReason, CanopySignedOut, CanopyTelemetryScopes,
    CanopyTelemetrySyncPolicy, CanopyUsageDataPolicy, CanopyWebLink,
};
use fleet_core::{CanopySignInId, Timestamp};

use super::{HeadlessApp, both, expect};
use crate::bridge::ConnState;
use crate::bridge::{
    Command, DEMO_CANOPY_KEY_NAME, Update, demo_canopy_account, demo_canopy_signed_in,
};
use crate::model::canopy::{WEB_ACCOUNT_CHANGED, WEB_OPENED};
use crate::model::{
    CanopyCard, CanopyFailure, CanopyOpKind, CanopySignInUpdate, Ingest, IngestBlock,
    SettingsSection, TurnSignal, TurnSignalBlock,
};
use crate::state::AppState;

/// The made-up consent page a sign-in opens.
const AUTHORIZE_URL: &str = "https://canopy.example.com/authorize?attempt=demo";

/// The number of the last Canopy command sent of the kind `pick` reads.
fn last(app: &mut HeadlessApp, pick: fn(&Command) -> Option<u64>) -> Result<u64> {
    app.sent_commands()
        .iter()
        .rev()
        .find_map(pick)
        .ok_or_else(|| anyhow!("the Canopy page sent no such request"))
}

/// A read the page numbered, answered with `state` (another client changed
/// the account).
fn account(app: &mut HeadlessApp, state: CanopyAccountState) -> Update {
    Update::CanopyAccount {
        seq: app.with_state(|s, _| s.settings.canopy.begin_read()),
        result: Ok(demo_canopy_account(state)),
        daemon: Some(demo_daemon()),
    }
}

/// Answers the cached read an action's end asked for with `state`: a reply
/// only notes its outcome, the read sets the account.
fn answer_reread(app: &mut HeadlessApp, state: CanopyAccountState) -> Result<()> {
    let seq = last(app, |c| match c {
        Command::ReadCanopy { seq } => Some(*seq),
        _ => None,
    })?;
    app.bridge_says(vec![Update::CanopyAccount {
        seq,
        result: Ok(demo_canopy_account(state)),
        daemon: Some(demo_daemon()),
    }]);
    Ok(())
}

/// A signed-in account whose turn-signal choice is `choice` under `orgs`.
fn with_signal(
    choice: Option<bool>,
    orgs: Vec<CanopyOrgPolicies>,
    enforcement_unavailable: bool,
) -> CanopyAccountState {
    let mut signed = demo_canopy_signed_in(false);
    signed.telemetry.turn_signal = choice;
    signed.telemetry.organizations = orgs;
    signed.telemetry.enforcement_unavailable = enforcement_unavailable;
    CanopyAccountState::SignedIn(Box::new(signed))
}

/// The turn signal the page shows now.
fn shown_signal(app: &mut HeadlessApp) -> Option<TurnSignal> {
    app.with_state(|s, _| match s.settings.canopy.card() {
        CanopyCard::SignedIn { account, .. } | CanopyCard::Expired { account, .. } => {
            Some(TurnSignal::of(account))
        }
        _ => None,
    })
}

/// Stores `on` through the switch and answers it the way fleetd would:
/// the reply (which must not change the card), then the cached read.
fn switch_turn_signal(app: &mut HeadlessApp, on: bool) -> Result<()> {
    let before = shown_signal(app);
    app.forget_commands();
    app.with_state(|s, cx| s.set_canopy_turn_signal(on, cx));
    let id = last(app, |c| match c {
        &Command::SetCanopyTurnSignal { id, .. } => Some(id),
        _ => None,
    })?;
    expect(
        app.sent_commands() == [Command::SetCanopyTurnSignal { id, on }],
        "the switch did not send exactly one set_canopy_telemetry",
    )?;
    app.bridge_says(vec![Update::CanopyTurnSignal {
        id,
        result: Ok(demo_canopy_account(with_signal(
            Some(on),
            Vec::new(),
            false,
        ))),
    }]);
    expect(
        shown_signal(app) == before,
        "the reply set the account; only reads may",
    )?;
    answer_reread(app, with_signal(Some(on), Vec::new(), false))?;
    expect(
        shown_signal(app).is_some_and(|s| s.preference == on && s.effective == on),
        "the read after the switch did not show the choice",
    )
}

/// The turn-signal switch: off, on, and blocked (`settings-canopy-turn-signal-*`).
fn check_turn_signal(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    switch_turn_signal(app, false)?;
    both(app, "canopy-turn-signal-off", shoot)?;
    switch_turn_signal(app, true)?;
    both(app, "canopy-turn-signal-on", shoot)?;

    // An organization prohibits it: shown off, the person's choice beside it,
    // and the switch sends nothing.
    let org = |prohibits: bool, unreadable: bool| CanopyOrgPolicies {
        organization: "org_1".to_owned(),
        organization_name: "Example Org".to_owned(),
        usage_data: prohibits.then_some(CanopyUsageDataPolicy {
            active_use_signal: true,
        }),
        telemetry_sync: None,
        other_kinds: Vec::new(),
        unreadable,
    };
    let prohibited = account(app, with_signal(Some(true), vec![org(true, false)], false));
    app.bridge_says(vec![prohibited]);
    expect(
        shown_signal(app).is_some_and(|s| {
            s.preference && !s.effective && s.block == Some(TurnSignalBlock::Prohibited)
        }),
        "a prohibiting organization did not show the signal off",
    )?;
    app.forget_commands();
    app.with_state(|s, cx| s.set_canopy_turn_signal(false, cx));
    expect(
        app.sent_commands().is_empty(),
        "a blocked switch sent a change",
    )?;
    both(app, "canopy-turn-signal-prohibited", shoot)?;

    // A policy fleet cannot read fails closed with its own reason.
    let unreadable = account(app, with_signal(None, vec![org(false, true)], true));
    app.bridge_says(vec![unreadable]);
    expect(
        shown_signal(app).is_some_and(|s| {
            s.preference && !s.effective && s.block == Some(TurnSignalBlock::Unreadable)
        }),
        "an unreadable policy did not fail closed",
    )?;
    shoot(app, "settings-canopy-turn-signal-unreadable-dark.png")?;

    // Back to a plain signed-in account for the rest of the walk.
    let plain = account(app, with_signal(None, Vec::new(), false));
    app.bridge_says(vec![plain]);
    Ok(())
}

/// A signed-in account whose ingest choice is `choice` under one
/// organization's telemetry-sync `policy`, when given.
fn with_ingest(
    choice: Option<bool>,
    policy: Option<CanopyTelemetrySyncPolicy>,
) -> CanopyAccountState {
    let mut signed = demo_canopy_signed_in(false);
    signed.telemetry.ingest = choice;
    signed.telemetry.organizations = policy
        .map(|policy| CanopyOrgPolicies {
            organization: "org_1".to_owned(),
            organization_name: "Example Org".to_owned(),
            usage_data: None,
            telemetry_sync: Some(policy),
            other_kinds: Vec::new(),
            unreadable: false,
        })
        .into_iter()
        .collect();
    CanopyAccountState::SignedIn(Box::new(signed))
}

/// The ingest switch the page shows now.
fn shown_ingest(app: &mut HeadlessApp) -> Option<Ingest> {
    app.with_state(|s, _| match s.settings.canopy.card() {
        CanopyCard::SignedIn { account, .. } | CanopyCard::Expired { account, .. } => {
            Some(Ingest::of(account))
        }
        _ => None,
    })
}

/// Clicks the ingest switch to `on`: exactly one `set_canopy_ingest`, whose
/// number it returns.
fn click_ingest(app: &mut HeadlessApp, on: bool) -> Result<u64> {
    app.forget_commands();
    app.with_state(|s, cx| s.set_canopy_ingest(on, cx));
    let id = last(app, |c| match c {
        &Command::SetCanopyIngest { id, .. } => Some(id),
        _ => None,
    })?;
    expect(
        app.sent_commands() == [Command::SetCanopyIngest { id, on }],
        "the ingest switch did not send exactly one set_canopy_ingest",
    )?;
    Ok(id)
}

/// The ingest switch (`settings-canopy-ingest-*`): hidden on an older
/// fleetd, off by default, on, pending, failed, locked off when prohibited,
/// and the required note.
fn check_ingest(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    let serves = |app: &mut HeadlessApp, on: bool| {
        app.with_state(|s, cx| {
            if let ConnState::Connected(daemon) = &mut s.conn {
                daemon.canopy_ingest = on;
            }
            cx.notify();
        });
    };
    serves(app, false);
    shoot(app, "settings-canopy-ingest-hidden-dark.png")?;
    serves(app, true);

    let plain = account(app, with_ingest(None, None));
    app.bridge_says(vec![plain]);
    expect(
        shown_ingest(app).is_some_and(|s| !s.preference && !s.effective && s.block.is_none()),
        "ingest was not off by default",
    )?;
    both(app, "canopy-ingest-off", shoot)?;

    // On: pending until fleetd answers, then the cached read shows it.
    let id = click_ingest(app, true)?;
    shoot(app, "settings-canopy-ingest-pending-dark.png")?;
    app.bridge_says(vec![Update::CanopyIngest {
        id,
        result: Ok(demo_canopy_account(with_ingest(Some(true), None))),
    }]);
    expect(
        shown_ingest(app).is_some_and(|s| !s.preference),
        "the ingest reply set the account; only reads may",
    )?;
    answer_reread(app, with_ingest(Some(true), None))?;
    expect(
        shown_ingest(app).is_some_and(|s| s.preference && s.effective),
        "the read after the switch did not show ingest on",
    )?;
    both(app, "canopy-ingest-on", shoot)?;

    // Off fails: the error shows and the last choice (on) stays.
    let id = click_ingest(app, false)?;
    app.bridge_says(vec![Update::CanopyIngest {
        id,
        result: Err(CanopyFailure::Other("fleetd refused".to_owned())),
    }]);
    answer_reread(app, with_ingest(Some(true), None))?;
    expect(
        shown_ingest(app).is_some_and(|s| s.preference)
            && app.with_state(|s, _| {
                s.settings
                    .canopy
                    .error()
                    .is_some_and(|e| e.contains("metadata sharing"))
            }),
        "a failed ingest change did not show the error beside the last choice",
    )?;
    shoot(app, "settings-canopy-ingest-failed-dark.png")?;

    // Prohibited: locked off, and a click sends nothing.
    let metadata = CanopyTelemetryScopes {
        metadata: true,
        ..CanopyTelemetryScopes::default()
    };
    let prohibited = account(
        app,
        with_ingest(
            Some(true),
            Some(CanopyTelemetrySyncPolicy {
                scopes: CanopyTelemetryScopes::default(),
                prohibited_scopes: Some(metadata),
            }),
        ),
    );
    app.bridge_says(vec![prohibited]);
    expect(
        shown_ingest(app).is_some_and(|s| !s.effective && s.block == Some(IngestBlock::Prohibited)),
        "a prohibiting organization did not lock ingest off",
    )?;
    app.forget_commands();
    app.with_state(|s, cx| s.set_canopy_ingest(false, cx));
    app.with_state(|s, cx| s.set_canopy_ingest(true, cx));
    expect(
        app.sent_commands().is_empty(),
        "a locked ingest switch sent a change",
    )?;
    both(app, "canopy-ingest-prohibited", shoot)?;

    // Required: a note, never turned on.
    let required = account(
        app,
        with_ingest(
            None,
            Some(CanopyTelemetrySyncPolicy {
                scopes: metadata,
                prohibited_scopes: None,
            }),
        ),
    );
    app.forget_commands();
    app.bridge_says(vec![required]);
    expect(
        shown_ingest(app).is_some_and(|s| s.required && !s.preference)
            && !app
                .sent_commands()
                .iter()
                .any(|c| matches!(c, Command::SetCanopyIngest { .. })),
        "a requiring organization turned ingest on",
    )?;
    shoot(app, "settings-canopy-ingest-required-dark.png")?;

    let plain = account(app, with_ingest(None, None));
    app.bridge_says(vec![plain]);
    Ok(())
}

/// A made-up signed-in web link: it must reach the opener and nothing else.
const WEB_URL: &str = "https://canopy.example.com/auth/web?token=headless-secret-0001";

/// **Open Canopy web**: shown only when signed in and accepted, one request
/// per click, a stale reply opens nothing, and the link appears in no
/// `Debug` and no state (`settings-canopy-open-web-*`).
fn check_open_web(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    let available = |app: &mut HeadlessApp| app.with_state(|s, _| s.canopy_web_available());
    // Hidden when signed out or expired.
    let out = account(app, CanopyAccountState::SignedOut { reason: None });
    app.bridge_says(vec![out]);
    expect(!available(app), "Open Canopy web showed while signed out")?;
    let expired = account(
        app,
        CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(true))),
    );
    app.bridge_says(vec![expired]);
    expect(!available(app), "Open Canopy web showed while expired")?;
    let plain = account(app, with_signal(None, Vec::new(), false));
    app.bridge_says(vec![plain]);
    expect(available(app), "Open Canopy web was hidden while signed in")?;

    let opened = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let recorder = crate::opener::RecordingOpener(std::rc::Rc::clone(&opened));
    app.cx.update(|cx| crate::opener::set_opener(cx, recorder));

    // Two clicks while the first is out: one request.
    app.forget_commands();
    app.with_state(AppState::open_canopy_web);
    app.with_state(AppState::open_canopy_web);
    let id = last(app, |c| match c {
        &Command::OpenCanopyWeb { id } => Some(id),
        _ => None,
    })?;
    expect(
        app.sent_commands() == [Command::OpenCanopyWeb { id }],
        "two clicks sent other than one open_canopy_web",
    )?;
    shoot(app, "settings-canopy-open-web-opening-dark.png")?;

    // A reply for another number opens nothing.
    app.bridge_says(vec![Update::CanopyWebOpened {
        id: id + 99,
        result: Ok(CanopyWebLink {
            url: WEB_URL.to_owned(),
        }),
    }]);
    expect(
        opened.borrow().is_empty(),
        "a stale web link reached the browser",
    )?;

    let reply = Update::CanopyWebOpened {
        id,
        result: Ok(CanopyWebLink {
            url: WEB_URL.to_owned(),
        }),
    };
    expect(
        !format!("{reply:?}").contains("headless-secret"),
        "the web link showed in the update's Debug",
    )?;
    app.bridge_says(vec![reply]);
    expect(
        opened.borrow().as_slice() == [WEB_URL],
        "the web link was not opened exactly once",
    )?;
    let leaked = app.with_state(|s, _| {
        format!("{:?}{:?}", s.settings.canopy, s.commands).contains("headless-secret")
    });
    expect(!leaked, "the web link was kept in the page's state")?;
    expect(
        app.with_state(|s, _| s.settings.canopy.info() == Some(WEB_OPENED)),
        "the page did not say Canopy web opened",
    )?;
    both(app, "canopy-open-web", shoot)?;

    // A failure is a note in fleet's words.
    app.forget_commands();
    app.with_state(AppState::open_canopy_web);
    let id = last(app, |c| match c {
        &Command::OpenCanopyWeb { id } => Some(id),
        _ => None,
    })?;
    app.bridge_says(vec![Update::CanopyWebOpened {
        id,
        result: Err(CanopyFailure::Other("Canopy unreachable".to_owned())),
    }]);
    expect(
        app.with_state(|s, _| {
            s.settings.canopy.error() == Some("Couldn't open Canopy web (Canopy unreachable).")
        }),
        "a failed open did not say why",
    )?;
    expect(
        opened.borrow().len() == 1,
        "a failed open reached the browser",
    )?;
    shoot(app, "settings-canopy-open-web-failed-dark.png")?;

    // The account changes while a link is asked for: signed out, expired,
    // or another key signed in. The late link opens nothing and is kept
    // nowhere.
    let mut other = demo_canopy_signed_in(false);
    "key_other".clone_into(&mut other.key_id);
    for (name, changed) in [
        ("signed out", CanopyAccountState::SignedOut { reason: None }),
        (
            "expired",
            CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(true))),
        ),
        (
            "another key",
            CanopyAccountState::SignedIn(Box::new(other.clone())),
        ),
    ] {
        let plain = account(app, with_signal(None, Vec::new(), false));
        app.bridge_says(vec![plain]);
        let opened = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let recorder = crate::opener::RecordingOpener(std::rc::Rc::clone(&opened));
        app.cx.update(|cx| crate::opener::set_opener(cx, recorder));
        app.forget_commands();
        app.with_state(AppState::open_canopy_web);
        let id = last(app, |c| match c {
            &Command::OpenCanopyWeb { id } => Some(id),
            _ => None,
        })?;
        let read = account(app, changed);
        app.bridge_says(vec![read]);
        app.bridge_says(vec![Update::CanopyWebOpened {
            id,
            result: Ok(CanopyWebLink {
                url: WEB_URL.to_owned(),
            }),
        }]);
        expect(
            opened.borrow().is_empty(),
            &format!("{name}: a link for the previous account reached the browser"),
        )?;
        let (kept, said) = app.with_state(|s, _| {
            (
                format!("{:?}{:?}", s.settings.canopy, s.commands).contains("headless-secret"),
                s.settings.canopy.error() == Some(WEB_ACCOUNT_CHANGED),
            )
        });
        expect(!kept, &format!("{name}: the dropped link was kept"))?;
        expect(
            said,
            &format!("{name}: the page did not say the account changed"),
        )?;
    }
    shoot(app, "settings-canopy-open-web-account-changed-dark.png")?;
    // Back to a plain signed-in account for the rest of the walk.
    let plain = account(app, with_signal(None, Vec::new(), false));
    app.bridge_says(vec![plain]);
    Ok(())
}

/// Walks the page's cards and actions, writing `settings-canopy-*`.
pub(super) fn check_canopy(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    // Opening asks Canopy; nothing else. The ctrl-tab walk passed the page
    // already, so its refresh may still be out: no second one is sent.
    app.forget_commands();
    app.show_section(SettingsSection::Canopy);
    let op = app
        .with_state(|s, _| s.settings.canopy.op())
        .filter(|op| op.kind == CanopyOpKind::Refresh)
        .ok_or_else(|| anyhow!("opening Settings > Canopy left no refresh out"))?;
    let seq = op.id;
    let sent = app.sent_commands();
    expect(
        sent.is_empty() || sent == [Command::RefreshCanopy { seq }],
        "opening Settings > Canopy sent something other than one refresh",
    )?;
    shoot(app, "settings-canopy-loading-dark.png")?;

    // -- Signed out --
    app.bridge_says(vec![Update::CanopyAccount {
        seq,
        result: Ok(demo_canopy_account(CanopyAccountState::SignedOut {
            reason: None,
        })),
        daemon: Some(demo_daemon()),
    }]);
    both(app, "canopy-signed-out", shoot)?;

    // -- Signing in: the consent page opens, Copy link copies it --
    app.forget_commands();
    app.with_state(AppState::sign_in_canopy);
    let id = last(app, |c| match c {
        Command::CanopySignIn { id } => Some(*id),
        _ => None,
    })?;
    let opened = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let recorder = crate::opener::RecordingOpener(std::rc::Rc::clone(&opened));
    app.cx.update(|cx| crate::opener::set_opener(cx, recorder));
    app.bridge_says(vec![Update::CanopySignIn {
        id,
        update: CanopySignInUpdate::Started(Box::new(CanopySignInStarted {
            attempt: CanopySignInId::new(),
            authorize_url: AUTHORIZE_URL.to_owned(),
            redirect_uri: "http://127.0.0.1:1/callback".to_owned(),
            expires_at: Timestamp(Timestamp::now().0 + 600_000),
        })),
    }]);
    expect(
        opened.borrow().as_slice() == [AUTHORIZE_URL],
        "the consent page was not opened once",
    )?;
    app.with_state(|s, cx| s.copy_canopy_link(cx));
    let copied = app
        .cx
        .update(|cx| cx.read_from_clipboard().and_then(|item| item.text()));
    expect(
        copied.as_deref() == Some(AUTHORIZE_URL),
        "Copy link did not copy the consent page",
    )?;
    both(app, "canopy-signing-in", shoot)?;

    // -- Signed in: the reply is a note, then the cached read shows the card --
    app.forget_commands();
    app.bridge_says(vec![Update::CanopySignIn {
        id,
        update: CanopySignInUpdate::Finished(CanopySignInResult::SignedIn {
            account: Box::new(demo_canopy_account(CanopyAccountState::SignedIn(Box::new(
                demo_canopy_signed_in(false),
            )))),
            cleanup: None,
        }),
    }]);
    expect(
        app.with_state(|s, _| s.settings.canopy.authorize_url().is_none()),
        "the consent page outlived the sign-in",
    )?;
    answer_reread(
        app,
        CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(false))),
    )?;
    both(app, "canopy-signed-in", shoot)?;
    check_turn_signal(app, shoot)?;
    check_ingest(app, shoot)?;
    check_open_web(app, shoot)?;

    // -- Signing in again: the replaced key's revoke failed. The warning
    //    names it and outlives the read that follows --
    app.with_state(AppState::sign_in_canopy);
    let again = last(app, |c| match c {
        Command::CanopySignIn { id } => Some(*id),
        _ => None,
    })?;
    app.forget_commands();
    app.bridge_says(vec![Update::CanopySignIn {
        id: again,
        update: CanopySignInUpdate::Finished(CanopySignInResult::SignedIn {
            account: Box::new(demo_canopy_account(CanopyAccountState::SignedIn(Box::new(
                demo_canopy_signed_in(false),
            )))),
            cleanup: Some(CanopyKeyCleanup {
                revoked: false,
                error: Some("timeout".to_owned()),
                key_name: DEMO_CANOPY_KEY_NAME.to_owned(),
                unrevoked_key_ids: vec!["key_old".to_owned()],
            }),
        }),
    }]);
    answer_reread(
        app,
        CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(false))),
    )?;
    let warning = app.with_state(|s, _| s.settings.canopy.unrevoked().map(str::to_owned));
    expect(
        warning.as_deref().is_some_and(|w| {
            w.contains("key_old")
                && w.contains(&format!("\"{DEMO_CANOPY_KEY_NAME}\""))
                && w.contains("Canopy web's API keys")
        }),
        "an unrevoked replaced key was not named after the read landed",
    )?;
    expect(
        app.with_state(|s, _| {
            s.settings
                .canopy
                .info()
                .is_none_or(|i| !i.contains("revoked"))
        }),
        "the page claimed a revoke Canopy did not confirm",
    )?;
    shoot(app, "settings-canopy-signed-in-unrevoked-dark.png")?;

    // A catalog change while the page shows reads fleetd's memory only.
    app.forget_commands();
    app.bridge_says(vec![Update::Event(
        fleet_protocol::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy),
    )]);
    expect(
        matches!(app.sent_commands().as_slice(), [Command::ReadCanopy { .. }]),
        "a Canopy catalog change did not read the cached account once",
    )?;

    // Refresh is busy until it answers.
    app.with_state(AppState::refresh_canopy);
    shoot(app, "settings-canopy-refreshing-dark.png")?;
    let seq = last(app, |c| match c {
        Command::RefreshCanopy { seq } => Some(*seq),
        _ => None,
    })?;
    app.bridge_says(vec![Update::CanopyAccount {
        seq,
        result: Err(CanopyFailure::Other(
            "Canopy refresh unavailable".to_owned(),
        )),
        daemon: Some(demo_daemon()),
    }]);
    shoot(app, "settings-canopy-refresh-failed-dark.png")?;

    // -- Expired --
    let expired = account(
        app,
        CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(true))),
    );
    app.bridge_says(vec![expired]);
    both(app, "canopy-expired", shoot)?;

    // -- Sign out: the confirmation, then signed out --
    app.forget_commands();
    app.with_state(AppState::request_canopy_sign_out);
    app.settle();
    expect(app.has_overlay(), "Sign out did not ask first")?;
    both(app, "canopy-sign-out-confirm", shoot)?;
    app.press("escape")?;
    expect(
        !app.has_overlay() && app.sent_commands().is_empty(),
        "Escape did not dismiss the confirmation without signing out",
    )?;
    // What the confirmation's Sign out runs.
    app.with_state(AppState::sign_out_canopy);
    let out = last(app, |c| match c {
        Command::CanopySignOut { id } => Some(*id),
        _ => None,
    })?;
    app.forget_commands();
    app.bridge_says(vec![Update::CanopySignedOut {
        id: out,
        result: Ok(CanopySignedOut {
            revoked: false,
            error: Some("unreachable".to_owned()),
        }),
    }]);
    answer_reread(app, CanopyAccountState::SignedOut { reason: None })?;
    expect(
        app.with_state(|s, _| {
            s.settings
                .canopy
                .unrevoked()
                .is_some_and(|w| w.contains("key_demo") && w.contains(DEMO_CANOPY_KEY_NAME))
        }),
        "the unconfirmed revoke did not name the signed-out key",
    )?;
    shoot(app, "settings-canopy-signed-out-unrevoked-dark.png")?;

    // -- The keychain, and an older fleetd --
    let keychain = account(
        app,
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable),
        },
    );
    app.bridge_says(vec![keychain]);
    both(app, "canopy-keychain", shoot)?;
    let seq = app.with_state(|s, _| s.settings.canopy.begin_read());
    app.bridge_says(vec![Update::CanopyAccount {
        seq,
        result: Err(CanopyFailure::Outdated),
        daemon: Some(demo_daemon()),
    }]);
    shoot(app, "settings-canopy-old-daemon-dark.png")?;

    // Leaving the page: a Canopy change still reads fleetd's memory once
    // (it may toast), never the network.
    app.show_section(SettingsSection::General);
    announce(app)
}

/// A committed account change, as fleetd records it.
fn change(
    seq: u64,
    kind: fleet_core::canopy::CanopyChangeKind,
    account: Option<&str>,
    previous: Option<&str>,
) -> fleet_core::canopy::CanopyAccountChange {
    let who = |email: &str| fleet_core::canopy::CanopyIdentity {
        email: email.to_owned(),
        organization: email
            .ends_with("example.com")
            .then(|| "Example Org".to_owned()),
    };
    fleet_core::canopy::CanopyAccountChange {
        seq,
        kind,
        account: account.map(who),
        previous: previous.map(who),
        at: Timestamp::now(),
    }
}

/// Answers the newest cached read with `state` and `last_change`; returns
/// the cards shown then, newest last, as (title, message).
fn read_with(
    app: &mut HeadlessApp,
    state: CanopyAccountState,
    last_change: Option<fleet_core::canopy::CanopyAccountChange>,
) -> Result<Vec<(String, String)>> {
    read_from(app, demo_daemon(), state, last_change)
}

/// The demo daemon's identity, as the bridge tags its reads.
fn demo_daemon() -> crate::bridge::DaemonId {
    let demo = crate::bridge::demo_daemon_summary();
    (demo.pid, demo.started_at)
}

/// Answers the newest cached read as the daemon `daemon` would.
fn read_from(
    app: &mut HeadlessApp,
    daemon: crate::bridge::DaemonId,
    state: CanopyAccountState,
    last_change: Option<fleet_core::canopy::CanopyAccountChange>,
) -> Result<Vec<(String, String)>> {
    let seq = last(app, |c| match c {
        Command::ReadCanopy { seq } => Some(*seq),
        _ => None,
    })?;
    let mut account = demo_canopy_account(state);
    account.last_change = last_change;
    app.bridge_says(vec![Update::CanopyAccount {
        seq,
        result: Ok(account),
        daemon: Some(daemon),
    }]);
    Ok(cards(app))
}

fn cards(app: &mut HeadlessApp) -> Vec<(String, String)> {
    app.with_state(|s, _| {
        s.toasts
            .cards()
            .map(|c| (c.title.clone(), c.message.clone().unwrap_or_default()))
            .collect()
    })
}

/// A change the daemon announces (`catalog_changed{canopy}`): the app reads
/// the cached account once, whatever page is open.
fn announce(app: &mut HeadlessApp) -> Result<()> {
    app.forget_commands();
    app.bridge_says(vec![Update::Event(
        fleet_protocol::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy),
    )]);
    let sent = app.sent_commands();
    expect(
        matches!(sent.as_slice(), [Command::ReadCanopy { .. }]),
        &format!("a Canopy change sent {sent:?}, not one cached read"),
    )
}

/// The account-change toasts (`toast-canopy-*`): each committed sign-in,
/// replace and sign-out toasts once on whatever page is open and names the
/// committed account; the first read after connecting, a cancelled sign-in
/// and a pending one never do. Cards close by their button, by their clock,
/// and the clock holds under the pointer.
#[expect(
    clippy::too_many_lines,
    reason = "one scripted walk through every account change, in order"
)]
pub(super) fn check_toasts(
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    use fleet_core::canopy::CanopyChangeKind::{Replaced, SignedIn, SignedOut};

    use crate::model::TOAST_LIFETIME;

    let signed_in = || CanopyAccountState::SignedIn(Box::new(demo_canopy_signed_in(false)));
    let signed_out = || CanopyAccountState::SignedOut { reason: None };
    let signing_in = || CanopyAccountState::SigningIn {
        attempt: CanopySignInId::new(),
        expires_at: Timestamp(Timestamp::now().0 + 600_000),
    };
    let mut app = HeadlessApp::demo(8, crate::theme::ThemeMode::Dark)?;
    // The worktree page, not Settings: the toast must show anywhere.
    expect(app.select_worktree(), "the demo fleet has no worktree")?;
    app.settle();

    // The first read after connecting is the baseline, whatever it says.
    let shown = read_with(
        &mut app,
        signed_in(),
        Some(change(3, SignedIn, Some("user@example.com"), None)),
    )?;
    expect(shown.is_empty(), "the first read after connecting toasted")?;

    // Sign-in: one card naming the account.
    announce(&mut app)?;
    let shown = read_with(
        &mut app,
        signed_in(),
        Some(change(4, SignedIn, Some("user@example.com"), None)),
    )?;
    expect(
        shown
            == [(
                "Signed in to Canopy".to_owned(),
                "user@example.com · Example Org".to_owned(),
            )],
        &format!("a sign-in showed {shown:?}"),
    )?;
    both_toast(&mut app, "toast-canopy-signed-in", shoot)?;

    // A replace that is pending, then cancelled: no change committed.
    for state in [signing_in(), signed_in()] {
        announce(&mut app)?;
        let shown = read_with(
            &mut app,
            state,
            Some(change(4, SignedIn, Some("user@example.com"), None)),
        )?;
        expect(shown.len() == 1, "a pending or cancelled sign-in toasted")?;
    }

    // A replace that committed, and at once a new pending sign-in: the
    // card names the committed account, not the pending attempt.
    announce(&mut app)?;
    let shown = read_with(
        &mut app,
        signing_in(),
        Some(change(
            5,
            Replaced,
            Some("other@example.org"),
            Some("user@example.com"),
        )),
    )?;
    expect(
        shown.last()
            == Some(&(
                "Canopy account changed".to_owned(),
                "user@example.com → other@example.org".to_owned(),
            )),
        &format!("a replace showed {shown:?}"),
    )?;

    // Sign-out: names the account that left.
    announce(&mut app)?;
    let shown = read_with(
        &mut app,
        CanopyAccountState::SignedOut { reason: None },
        Some(change(6, SignedOut, None, Some("user@example.com"))),
    )?;
    expect(
        shown.last()
            == Some(&(
                "Signed out of Canopy".to_owned(),
                "user@example.com · Example Org".to_owned(),
            )),
        &format!("a sign-out showed {shown:?}"),
    )?;
    expect(shown.len() == 3, "the three changes are not three cards")?;
    both_toast(&mut app, "toast-canopy-stack", shoot)?;

    // Missed changes say so; the stack keeps a few cards at most.
    announce(&mut app)?;
    let shown = read_with(
        &mut app,
        signed_in(),
        Some(change(9, SignedIn, Some("user@example.com"), None)),
    )?;
    expect(
        shown.len() == crate::model::MAX_TOASTS
            && shown
                .last()
                .is_some_and(|(_, m)| m.ends_with("(latest of 3 changes)")),
        &format!("skipped changes showed {shown:?}"),
    )?;

    // The close button closes its card.
    let newest = app
        .with_state(|s, _| s.toasts.cards().last().map(|c| c.id))
        .ok_or_else(|| anyhow!("no card to close"))?;
    app.with_state(|s, cx| s.dismiss_toast(newest, cx));
    expect(cards(&mut app).len() == 2, "the close button left its card")?;

    // The clock holds while no window is active (the headless window starts
    // so), then under the pointer, then runs out.
    app.advance(TOAST_LIFETIME + std::time::Duration::from_secs(1));
    expect(cards(&mut app).len() == 2, "a card left while away")?;
    let window = app.window;
    app.cx
        .update_window(window.into(), |_, window, _| window.activate_window())?;
    app.with_state(|s, _| s.hover_toasts(true));
    app.advance(TOAST_LIFETIME + std::time::Duration::from_secs(1));
    expect(cards(&mut app).len() == 2, "a card left under the pointer")?;
    app.with_state(|s, _| s.hover_toasts(false));
    app.advance(TOAST_LIFETIME + std::time::Duration::from_secs(1));
    expect(cards(&mut app).is_empty(), "the cards outlived their clock")?;

    // A reconnect to the same daemon keeps the baseline: a change made
    // while disconnected still toasts, once.
    let seen = app.with_state(|s, _| s.settings.canopy.last_change().map_or(0, |c| c.seq));
    app.bridge_says(vec![Update::Conn(ConnState::Reconnecting { attempt: 1 })]);
    app.forget_commands();
    app.bridge_says(vec![Update::Conn(ConnState::Connected(
        crate::bridge::demo_daemon_summary(),
    ))]);
    announce(&mut app)?;
    let shown = read_with(
        &mut app,
        signed_out(),
        Some(change(seen + 1, SignedOut, None, Some("user@example.com"))),
    )?;
    expect(
        shown.len() == 1,
        "a change made while disconnected from the same daemon did not toast",
    )?;
    app.with_state(|s, cx| {
        for id in s.toasts.cards().map(|c| c.id).collect::<Vec<_>>() {
            s.dismiss_toast(id, cx);
        }
    });

    // A restarted daemon (another pid and start time) starts `seq` again: its
    // first read is the new baseline, whatever it says, and its next change
    // toasts.
    let restarted = (4242, fleet_core::Timestamp(demo_daemon().1.0 + 60_000));
    announce(&mut app)?;
    let shown = read_from(
        &mut app,
        restarted,
        signed_in(),
        Some(change(1, SignedIn, Some("user@example.com"), None)),
    )?;
    expect(
        shown.is_empty(),
        "the first read from a restarted daemon toasted",
    )?;
    announce(&mut app)?;
    let shown = read_from(
        &mut app,
        restarted,
        signed_out(),
        Some(change(2, SignedOut, None, Some("user@example.com"))),
    )?;
    expect(
        shown.len() == 1,
        "the restarted daemon's next change did not toast",
    )?;
    Ok(())
}

/// Shoots the toast in dark and light.
fn both_toast(
    app: &mut HeadlessApp,
    name: &str,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    shoot(app, &format!("{name}-dark.png"))?;
    app.toggle_theme();
    shoot(app, &format!("{name}-light.png"))?;
    app.toggle_theme();
    Ok(())
}
