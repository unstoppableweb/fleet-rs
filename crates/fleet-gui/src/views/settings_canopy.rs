//! Settings > Canopy: the Canopy cloud account fleetd signs in to, as one
//! card per state (signed out, signing in, signed in, expired), and the
//! sign-out confirmation. Nothing here owns state: the card is rebuilt from
//! [`CanopyModel`](crate::model::CanopyModel) each frame and a click calls an
//! `AppState` method (`state/canopy.rs`). No key ever reaches the page, and
//! the sign-in's address is never shown, only copied on request.

use fleet_core::canopy::CanopySignedIn;
use gpui::{
    AnyElement, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div,
};

use super::settings::on_state;
use super::settings_proxy::button_row;
use crate::actions::OVERLAY_CONTEXT;
use crate::bridge::ConnState;
use crate::model::canopy::{
    KEYCHAIN_HELP_LABEL, KEYCHAIN_HELP_URL, KEYCHAIN_UNAVAILABLE, OUTDATED,
};
use crate::model::{
    CanopyCard, CanopyModel, CanopyOpKind, Ingest, IngestBlock, TurnSignal, TurnSignalBlock,
};
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Dialog, Fact, FactsSection, InlineNote, NoteTone,
};

/// What the sign-out confirmation says it does.
const SIGN_OUT_EFFECT: &str = "fleetd revokes its Canopy key, so Canopy stops accepting it, and forgets the sign-in on this machine. You can sign in again at any time.";

fn button(
    id: &'static str,
    label: &'static str,
    variant: ButtonVariant,
    disabled: bool,
    state: &Entity<AppState>,
    f: fn(&mut AppState, &mut Context<'_, AppState>),
) -> AnyElement {
    Button::new(id, label)
        .size(ButtonSize::Compact)
        .variant(variant)
        .disabled(disabled)
        .on_click(on_state(state, f))
        .into_any_element()
}

fn note(tone: NoteTone, text: impl Into<gpui::SharedString>) -> AnyElement {
    InlineNote::new(tone, text).into_any_element()
}

/// The account's facts.
fn account_facts(origin: &str, account: &CanopySignedIn) -> AnyElement {
    let mut section = FactsSection::new("Account")
        .fact(Fact::new("Name", account.account.name.clone()))
        .fact(Fact::new("Email", account.account.email.clone()))
        .fact(Fact::new(
            "Organizations",
            if account.organizations.is_empty() {
                "None".to_owned()
            } else {
                account
                    .organizations
                    .iter()
                    .map(|o| o.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            },
        ));
    if let Some(key) = &account.key_name {
        section = section.fact(Fact::new("Key", key.clone()));
    }
    section
        .fact(Fact::new("Canopy", origin.to_owned()).mono())
        .into_any_element()
}

/// The switch's label.
const TURN_SIGNAL_LABEL: &str = "Count turns I start";
/// What the switch sends (D5).
const TURN_SIGNAL_WHAT: &str = "Canopy gets a one-way hash of each turn you start; no prompt, code, path, project, model or token count.";

/// The ingest switch's label.
const INGEST_LABEL: &str = "Share turn metadata";
/// What the ingest switch sends.
const INGEST_WHAT: &str = "Per-turn metadata of turns you start in Claude or Codex: harness, model, outcome, times, token counts, cost and delegation count, sent privately to your Canopy account under the project's name. Never prompts, replies, code, paths, summaries, plans, pull requests or branch names.";
/// Why the ingest switch is locked off.
const INGEST_PROHIBITED: &str =
    "An organization of this account prohibits sharing metadata (or its policy could not be read).";
/// The note while an organization requires ingest and it is not on.
const INGEST_REQUIRED: &str =
    "An organization requires metadata sharing. Fleet does not turn it on for you.";

const fn on_off(on: bool) -> &'static str {
    if on { "On" } else { "Off" }
}

/// The "Usage data" section: each switch this fleetd serves, then the
/// ingest's required note.
fn usage_data(
    app: &AppState,
    state: &Entity<AppState>,
    account: &CanopySignedIn,
) -> Vec<AnyElement> {
    let ConnState::Connected(daemon) = &app.conn else {
        return Vec::new();
    };
    let (canopy_telemetry, canopy_ingest) = (daemon.canopy_telemetry, daemon.canopy_ingest);
    if !canopy_telemetry && !canopy_ingest {
        return Vec::new();
    }
    let mut section = FactsSection::new("Usage data");
    if canopy_telemetry {
        section = section.fact(turn_signal(app, state, account));
    }
    let mut out = Vec::with_capacity(2);
    let mut required = false;
    if canopy_ingest {
        let shown = Ingest::of(account);
        required = shown.required && !shown.effective;
        section = section.fact(ingest(app, state, shown));
    }
    out.push(section.into_any_element());
    if required {
        out.push(note(NoteTone::Info, INGEST_REQUIRED));
    }
    out
}

/// The ingest switch, as [`turn_signal`] but off by default and locked off
/// with one reason when an organization prohibits it or its policy is
/// unreadable.
fn ingest(app: &AppState, state: &Entity<AppState>, shown: Ingest) -> Fact {
    match shown.block {
        Some(block) => {
            let why = match block {
                IngestBlock::Prohibited => INGEST_PROHIBITED,
                IngestBlock::Expired => "Paused until you sign in again.",
            };
            Fact::new(INGEST_LABEL, on_off(shown.effective)).note(format!(
                "{why} Your setting: {}. {INGEST_WHAT}",
                on_off(shown.preference).to_lowercase()
            ))
        }
        None if app.settings.canopy.op().is_some() => {
            Fact::new(INGEST_LABEL, on_off(shown.preference)).note(INGEST_WHAT)
        }
        None => Fact::element(
            INGEST_LABEL,
            super::settings::on_off(
                "canopy-ingest",
                state,
                shown.preference,
                AppState::set_canopy_ingest,
            ),
        )
        .note(INGEST_WHAT),
    }
}

/// The turn-signal switch, on a fleetd that serves `set_canopy_telemetry`.
/// Fails closed: when something blocks the signal the value is shown as the
/// text "Off" with why, beside the person's own choice, never as a control
/// that would lie; while an action is out it is text too.
fn turn_signal(app: &AppState, state: &Entity<AppState>, account: &CanopySignedIn) -> Fact {
    let signal = TurnSignal::of(account);
    match signal.block {
        Some(block) => {
            let why = match block {
                TurnSignalBlock::Prohibited => "Your organization doesn't allow this",
                TurnSignalBlock::Unreadable => {
                    "fleet can't read your organization's policy, so it stays off"
                }
                TurnSignalBlock::Expired => "Paused until you sign in again",
            };
            Fact::new(TURN_SIGNAL_LABEL, on_off(signal.effective)).note(format!(
                "{why} (your setting: {}). {TURN_SIGNAL_WHAT}",
                on_off(signal.preference).to_lowercase()
            ))
        }
        None if app.settings.canopy.op().is_some() => {
            Fact::new(TURN_SIGNAL_LABEL, on_off(signal.preference)).note(TURN_SIGNAL_WHAT)
        }
        None => Fact::element(
            TURN_SIGNAL_LABEL,
            super::settings::on_off(
                "canopy-turn-signal",
                state,
                signal.preference,
                AppState::set_canopy_turn_signal,
            ),
        )
        .note(TURN_SIGNAL_WHAT),
    }
}

/// The origin, for a card with no account.
fn origin_facts(origin: &str) -> AnyElement {
    FactsSection::new("Account")
        .fact(Fact::new("Canopy", origin.to_owned()).mono())
        .into_any_element()
}

/// The section's content, in order.
pub(super) fn sections(app: &AppState, state: &Entity<AppState>) -> Vec<AnyElement> {
    let model: &CanopyModel = &app.settings.canopy;
    let op = model.op().map(|op| op.kind);
    let busy = op.is_some();
    let mut out: Vec<AnyElement> = Vec::new();
    match model.card() {
        CanopyCard::Loading => {
            out.push(note(
                NoteTone::Working,
                "Reading the Canopy account\u{2026}",
            ));
        }
        CanopyCard::Unsupported => out.push(note(NoteTone::Warning, OUTDATED)),
        CanopyCard::Failed(why) => {
            out.push(note(
                NoteTone::Destructive,
                format!("Could not read the Canopy account: {why}"),
            ));
        }
        CanopyCard::SignedOut { origin, keychain } => {
            out.push(origin_facts(origin));
            if keychain {
                out.push(note(NoteTone::Warning, KEYCHAIN_UNAVAILABLE));
                out.push(keychain_link());
            } else {
                out.push(note(
                    NoteTone::Info,
                    "Sign in to connect this fleet to your Canopy account. Your browser opens Canopy to approve it.",
                ));
            }
            out.push(button_row(vec![button(
                "canopy-sign-in",
                "Sign in",
                ButtonVariant::Primary,
                busy || keychain,
                state,
                AppState::sign_in_canopy,
            )]));
        }
        CanopyCard::SigningIn { origin, link } => {
            out.push(origin_facts(origin));
            out.push(note(NoteTone::Working, "Waiting for your browser\u{2026}"));
            let mut buttons = Vec::with_capacity(2);
            if link {
                buttons.push(
                    Button::new("canopy-copy-link", "Copy link")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click({
                            let state = state.clone();
                            move |_, _, cx| state.update(cx, |s, cx| s.copy_canopy_link(cx))
                        })
                        .into_any_element(),
                );
            }
            buttons.push(button(
                "canopy-cancel-sign-in",
                if op == Some(CanopyOpKind::Cancel) {
                    "Cancelling\u{2026}"
                } else {
                    "Cancel"
                },
                ButtonVariant::Secondary,
                busy || model.attempt().is_none(),
                state,
                AppState::cancel_canopy_sign_in,
            ));
            out.push(button_row(buttons));
        }
        CanopyCard::SignedIn { origin, account } => {
            out.push(account_facts(origin, account));
            out.extend(usage_data(app, state, account));
            let mut buttons = Vec::with_capacity(3);
            if app.canopy_web_available() {
                buttons.push(button(
                    "canopy-open-web",
                    if op == Some(CanopyOpKind::OpenWeb) {
                        "Opening\u{2026}"
                    } else {
                        "Open Canopy web"
                    },
                    ButtonVariant::Secondary,
                    busy,
                    state,
                    AppState::open_canopy_web,
                ));
            }
            buttons.extend([
                button(
                    "canopy-refresh",
                    if op == Some(CanopyOpKind::Refresh) {
                        "Refreshing\u{2026}"
                    } else {
                        "Refresh"
                    },
                    ButtonVariant::Secondary,
                    busy,
                    state,
                    AppState::refresh_canopy,
                ),
                sign_out_button(op, busy, state),
            ]);
            out.push(button_row(buttons));
        }
        CanopyCard::Expired { origin, account } => {
            out.push(account_facts(origin, account));
            out.extend(usage_data(app, state, account));
            out.push(note(
                NoteTone::Warning,
                "Canopy no longer accepts this sign-in. Sign in again to keep using your account here.",
            ));
            out.push(button_row(vec![
                button(
                    "canopy-sign-in-again",
                    "Sign in again",
                    ButtonVariant::Primary,
                    busy,
                    state,
                    AppState::sign_in_canopy,
                ),
                sign_out_button(op, busy, state),
            ]));
        }
        CanopyCard::Unknown { origin } => {
            out.push(origin_facts(origin));
            out.push(note(
                NoteTone::Info,
                "fleetd reports a sign-in state this app does not know. Update the app to see it.",
            ));
        }
    }
    if matches!(
        op,
        Some(CanopyOpKind::TurnSignal { .. } | CanopyOpKind::Ingest { .. })
    ) {
        out.push(note(NoteTone::Working, "Saving your choice\u{2026}"));
    }
    if let Some(info) = model.info() {
        out.push(note(NoteTone::Info, info.to_owned()));
    }
    if let Some(why) = model.error() {
        out.push(note(NoteTone::Destructive, why.to_owned()));
        if model.keychain_error() {
            out.push(keychain_link());
        }
    }
    if let Some(why) = model.unrevoked() {
        out.push(note(NoteTone::Warning, why.to_owned()));
    }
    out
}

fn sign_out_button(op: Option<CanopyOpKind>, busy: bool, state: &Entity<AppState>) -> AnyElement {
    button(
        "canopy-sign-out",
        if op == Some(CanopyOpKind::SignOut) {
            "Signing out\u{2026}"
        } else {
            "Sign out"
        },
        ButtonVariant::Secondary,
        busy,
        state,
        AppState::request_canopy_sign_out,
    )
}

/// The README section on the keychain, in the browser.
fn keychain_link() -> AnyElement {
    button_row(vec![
        Button::new("canopy-keychain-help", KEYCHAIN_HELP_LABEL)
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Ghost)
            .on_click(|_, _, cx| {
                crate::opener::open_url(KEYCHAIN_HELP_URL, cx);
            })
            .into_any_element(),
    ])
}

/// The confirmation before signing out.
pub(super) struct ConfirmCanopySignOut {
    state: Entity<AppState>,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmCanopySignOut {}

impl Focusable for ConfirmCanopySignOut {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmCanopySignOut {
    /// A confirmation over `state`.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            state,
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmCanopySignOut {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let dialog = Dialog::new("Sign out of Canopy?")
            .subtitle("The key fleet holds is revoked")
            .body(
                div()
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child(SIGN_OUT_EFFECT),
            )
            .action(
                Button::new("cancel-canopy-sign-out", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-canopy-sign-out", "Sign out")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.state.update(cx, AppState::sign_out_canopy);
                        cx.emit(DismissEvent);
                    })),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}
