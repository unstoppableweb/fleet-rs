//! The fleet command-line interface: a thin client of `fleetd`.
//!
//! Human-readable tables by default, `--json` for machine output on every
//! command (JSON lines for streams). Commands can start the daemon on demand
//! unless `--no-start` or `FLEET_NO_START=1` forbids it.
//!
//! Exit codes: 0 success (including a queued send receipt); 1 failure
//! (including a started `--wait` turn that did not complete); 2 usage error;
//! 3 no daemon when startup is disabled, or for `fleet daemon status`
//! (on Windows, status exits 1 for leftover discovery without a live daemon
//! or verified startup marker);
//! 4 conditional state mismatch; 5 unsupported conditional-send option or steering operation.

const BUILD_ID: &str = env!("FLEET_BUILD_ID_RESOLVED");
const DAEMON_NOT_RUNNING: u8 = 3;
const UNKNOWN_RESULT: &str = "The result is unknown. The request may still run in Fleet.";

mod cli;
mod cmd;
mod ctx;
mod follow;
mod out;
mod render;
mod resolve;

use std::io;
use std::process::ExitCode;

use clap::Parser as _;
use fleet_protocol::{ErrorCode, ProtoError, SessionStateKind};
use serde::Serialize;

/// What `--json` prints on stderr for a refused conditional send or steer, or
/// a refused project removal.
#[derive(Serialize)]
struct Refusal<'a> {
    /// `state_mismatch` (exit 4) or `unsupported_feature` (exit 5).
    code: &'static str,
    message: &'a str,
    /// The state the conditional check saw (`state_mismatch`).
    #[serde(skip_serializing_if = "Option::is_none")]
    actual_state: Option<SessionStateKind>,
    /// The option or capability the daemon or harness lacks (`unsupported_feature`).
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Details<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    holder: Option<fleet_protocol::error::RetryHolder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    local_work: &'a [fleet_core::model::LocalWork],
}

#[derive(Serialize)]
struct Details<'a> {
    /// `send_turn.options`, `send_turn.next_turn` or `steer_mid_turn`.
    feature: &'a str,
}

/// The exit code and JSON error for a refused conditional send or steer, or
/// `None` for any other failure. Exit 5 needs `delivery` (a send with
/// `--steer`, `--next-turn` or `--if-state`, or a steer), so other failures keep exit 1.
fn refusal(error: &ProtoError, delivery: bool) -> Option<(u8, Refusal<'_>)> {
    match error.code {
        ErrorCode::Conflict if error.holder.is_some() || !error.local_work.is_empty() => Some((
            1,
            Refusal {
                code: "conflict",
                message: &error.message,
                actual_state: None,
                details: None,
                holder: error.holder,
                retry_after_ms: error.retry_after_ms,
                local_work: &error.local_work,
            },
        )),
        ErrorCode::StateMismatch => Some((
            4,
            Refusal {
                code: "state_mismatch",
                message: &error.message,
                actual_state: error.actual_state,
                details: None,
                holder: None,
                retry_after_ms: None,
                local_work: &[],
            },
        )),
        ErrorCode::Unsupported if delivery => {
            let feature = error.unsupported_feature.as_deref().filter(|feature| {
                matches!(
                    *feature,
                    "send_turn.options" | "send_turn.next_turn" | "steer_mid_turn"
                )
            })?;
            Some((
                5,
                Refusal {
                    code: "unsupported_feature",
                    message: &error.message,
                    actual_state: None,
                    details: Some(Details { feature }),
                    holder: None,
                    retry_after_ms: None,
                    local_work: &[],
                },
            ))
        }
        _ => None,
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::var_os(fleet_core::session_credential::BACKGROUND_JOB_ENV).is_some() {
        out::note(
            "Fleet cannot run inside a background command: the job has no session credential.",
        );
        return ExitCode::FAILURE;
    }
    let cli = match cli::Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => return parse_failed(&error),
    };
    let as_json = cli.json.is_some();
    let extended_delivery = match &cli.command {
        cli::Command::Session {
            command: cli::SessionCommand::Steer { .. },
        } => true,
        cli::Command::Session {
            command:
                cli::SessionCommand::Send {
                    steer,
                    next_turn,
                    if_state,
                    ..
                },
        } => *steer || *next_turn || if_state.is_some(),
        _ => false,
    };
    match cmd::run(cli).await {
        Ok(code) => code,
        Err(error) => {
            let (code, text) = report(&error, as_json, extended_delivery);
            if let Some(text) = text {
                // A text error starts with "fleet: ".
                if as_json && text.starts_with('{') {
                    out::json_note(&text);
                } else {
                    out::note(&text);
                }
            }
            ExitCode::from(code)
        }
    }
}

/// A parse error (an unknown flag value echoes what was typed) through the
/// same filter as every other error line; help and version, which hold no
/// typed text, print as clap prints them.
fn parse_failed(error: &clap::Error) -> ExitCode {
    if !error.use_stderr() {
        let _ = error.print();
        return ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(1));
    }
    let options = || std::env::args_os().skip(1).take_while(|arg| arg != "--");
    let mut args = options();
    let commands = std::iter::from_fn(|| {
        loop {
            let arg = args.next()?;
            if arg == "--home" || arg == "--fleetd" {
                args.next()?;
            } else if !arg.as_encoded_bytes().starts_with(b"-") {
                return Some(arg);
            }
        }
    });
    if commands.take(2).eq(["run", "ext"]) {
        let json = options().any(|arg| arg == "--json");
        return cmd::extension_note(json, 2, cli::EXT_USAGE);
    }
    out::note(&parse_error_text(error));
    ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(2))
}

/// The text of a parse error as fleet prints it: plain (clap's own print
/// styles it and keeps typed control characters), every line made safe.
fn parse_error_text(error: &clap::Error) -> String {
    safe_lines(&error.render().to_string())
}

/// `text` with line breaks kept and every other control character replaced.
fn safe_lines(text: &str) -> String {
    text.trim_end_matches('\n')
        .split('\n')
        .map(render::terminal_safe)
        .collect::<Vec<_>>()
        .join("\n")
}

fn closed_output(error: &anyhow::Error) -> bool {
    use fleet_client::ClientError;
    let closed_pipe = error
        .chain()
        .filter_map(|e| e.downcast_ref::<io::Error>())
        .any(|e| e.kind() == io::ErrorKind::BrokenPipe);
    closed_pipe && error.chain().all(|cause| !cause.is::<ClientError>())
}

/// The exit code of a failed command and the line it prints on stderr
/// (none for a closed stdout pipe, `fleet ... | head`, which is no error).
fn report(error: &anyhow::Error, as_json: bool, delivery: bool) -> (u8, Option<String>) {
    if closed_output(error) {
        return (0, None);
    }
    let client_error = error
        .chain()
        .find_map(|e| e.downcast_ref::<fleet_client::ClientError>());
    if let Some(error @ fleet_client::ClientError::StartDisabled(_)) = client_error {
        let text = if as_json {
            serde_json::json!({"code": "daemon_not_running", "message": error.to_string()})
                .to_string()
        } else {
            format!("fleet: {error}")
        };
        return (DAEMON_NOT_RUNNING, Some(text));
    }
    if let Some(fleet_client::ClientError::Daemon(e)) = client_error
        && let Some((code, refusal)) = refusal(e, delivery)
    {
        let text = if as_json {
            serde_json::to_string(&refusal).unwrap_or_else(|_| plain(error))
        } else if let (Some(holder), Some(delay)) = (refusal.holder, refusal.retry_after_ms) {
            safe_lines(&format!(
                "fleet: {error:#}; holder: {holder}; retry after {delay} ms"
            ))
        } else {
            plain(error)
        };
        return (code, Some(text));
    }
    let own = error.downcast_ref::<ProtoError>();
    let mut message = own.map_or_else(|| format!("{error:#}"), |e| e.message.clone());
    // Only a shell keeps what was typed.
    if message.contains(fleet_core::address::HOLDS_KEY) {
        message.push_str(". If you typed a key, replace it: your shell history can hold it");
    }
    let code = match client_error {
        Some(fleet_client::ClientError::Daemon(e)) => e.code,
        Some(fleet_client::ClientError::Timeout { method, .. })
            if fleet_protocol::RequestBody::is_known_method(method) =>
        {
            message = format!("{message}. {UNKNOWN_RESULT}");
            ErrorCode::Timeout
        }
        // No code, or the one that `coded` kept.
        _ => own.map_or(ErrorCode::Unknown, |e| e.code),
    };
    let text = if as_json {
        let body = serde_json::json!({"code": code, "message": message}).to_string();
        out::escape_controls(&body).into_owned()
    } else {
        safe_lines(&format!("fleet: {message}"))
    };
    (1, Some(text))
}

/// The code of a failed request: the daemon's, or `timeout` at the client's limit.
fn code_of(error: &fleet_client::ClientError) -> Option<ErrorCode> {
    let timeout = matches!(error, fleet_client::ClientError::Timeout { .. });
    error.code().or(timeout.then_some(ErrorCode::Timeout))
}

/// An error with its own words and the code of the failed request, for `report`.
/// Without a code it stays as it is, so `report` still finds a closed pipe in it.
fn coded(code: Option<ErrorCode>, error: anyhow::Error) -> anyhow::Error {
    let Some(code) = code else { return error };
    ProtoError::new(code, format!("{error:#}")).into()
}

/// The text line of an error. Its words can come from the daemon or a
/// request (a label, a model id): never raw to a terminal.
fn plain(error: &anyhow::Error) -> String {
    safe_lines(&format!("fleet: {error:#}"))
}

#[cfg(test)]
mod tests {
    use fleet_protocol::{ErrorCode, ProtoError, SessionStateKind, handshake::feature};
    use serde_json::{Value, json};

    use super::refusal;

    #[test]
    fn a_refused_address_names_the_shell_history() {
        let refused = ProtoError::new(ErrorCode::InvalidRequest, fleet_core::address::HOLDS_KEY);
        let error = anyhow::Error::new(fleet_client::ClientError::Daemon(refused));
        for json in [false, true] {
            let (_, text) = super::report(&error, json, false);
            assert!(text.unwrap().contains("your shell history can hold it"));
        }
    }

    #[test]
    fn broken_pipe_in_client_error_reports_the_reason() {
        let error = anyhow::Error::new(fleet_client::ClientError::Io {
            context: "connection".into(),
            source: std::io::ErrorKind::BrokenPipe.into(),
        })
        .context("handshake");
        let (code, text) = super::report(&error, false, false);
        assert_eq!(code, 1);
        assert!(text.unwrap().contains("connection"));
    }

    /// The words of the command stay, in both forms, and the code goes with them.
    #[test]
    fn replaced_words_keep_the_code_of_the_request() {
        use fleet_client::ClientError;
        let timeout = ClientError::Timeout {
            method: "background_command",
            after: std::time::Duration::from_secs(600),
        };
        let refused = ClientError::Daemon(ProtoError::conflict("private detail"));
        for (error, code) in [(timeout, "timeout"), (refused, "conflict")] {
            let words = || anyhow::anyhow!("own words").context("start");
            let kept = super::coded(super::code_of(&error), words());
            let (exit, line) = super::report(&kept, true, true);
            assert_eq!(exit, 1);
            assert_eq!(
                serde_json::from_str::<Value>(&line.expect("a line")).expect("JSON"),
                json!({"code": code, "message": "start: own words"})
            );
            assert_eq!(
                super::report(&kept, false, true),
                super::report(&words(), false, true)
            );
        }
        // An answer that was no error has no code: a closed stdout pipe is still no error.
        let closed = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        assert_eq!(
            super::report(&super::coded(None, closed), true, false),
            (0, None)
        );
    }

    /// The `(exit, JSON)` of a refusal with its own shape, or `None` for the general one.
    fn mapped(error: &ProtoError, delivery: bool) -> Option<(u8, Value)> {
        refusal(error, delivery)
            .map(|(code, body)| (code, serde_json::to_value(body).expect("serializes")))
    }

    #[test]
    fn a_state_mismatch_is_exit_4_and_names_the_state_it_saw() {
        let mut error = ProtoError::new(ErrorCode::StateMismatch, "no message sent");
        error.actual_state = Some(SessionStateKind::Stopped);
        assert_eq!(
            mapped(&error, false),
            Some((
                4,
                json!({"code": "state_mismatch", "message": "no message sent", "actual_state": "stopped"})
            ))
        );
    }

    #[test]
    fn a_daemon_without_send_options_and_a_harness_that_cannot_steer_are_both_exit_5() {
        // The first is how fleet-client refuses an old daemon before sending.
        for feature_name in [feature::SEND_TURN_OPTIONS, "steer_mid_turn"] {
            let error = ProtoError::unsupported("refused").with_unsupported_feature(feature_name);
            assert_eq!(
                mapped(&error, true),
                Some((
                    5,
                    json!({
                        "code": "unsupported_feature",
                        "message": "refused",
                        "details": {"feature": feature_name},
                    })
                ))
            );
        }
    }

    /// A typed flag value clap echoes in its error never reaches the
    /// terminal raw.
    #[test]
    fn a_parse_error_line_is_terminal_safe() {
        use clap::Parser as _;
        let error = crate::cli::Cli::try_parse_from([
            "fleet",
            "session",
            "set",
            "ses_x",
            "--harness",
            "bad\u{7}\u{9b}x",
        ])
        .expect_err("an unknown harness");
        assert!(error.use_stderr());
        // clap's own (styled) print would echo the typed controls.
        let styled = error.render().ansi().to_string();
        assert!(styled.contains('\u{7}'), "{styled:?}");
        let shown = super::parse_error_text(&error);
        assert!(shown.contains("invalid value 'bad"), "{shown}");
        assert!(
            !shown.chars().any(|c| c.is_control() && c != '\n'),
            "{shown:?}"
        );
    }

    /// An error's words (a daemon refusal naming a label or model) never
    /// reach the terminal raw.
    #[test]
    fn an_error_line_is_terminal_safe() {
        let error = anyhow::anyhow!("refused: model m\u{1b}[31m\nsecond line");
        let (code, text) = super::report(&error, false, false);
        assert_eq!(code, 1);
        let text = text.unwrap_or_default();
        assert!(!text.contains('\u{1b}'), "{text}");
        assert!(text.ends_with("\nsecond line"), "line breaks stay: {text}");
    }

    #[test]
    fn other_unsupported_errors_and_codes_keep_exit_1() {
        let unrelated = ProtoError::unsupported("session cannot resume");
        assert_eq!(mapped(&unrelated, true), None);
        let other_feature = ProtoError::unsupported("x").with_unsupported_feature("something_else");
        assert_eq!(mapped(&other_feature, true), None);
        // Without a delivery option (a plain send or steer) nothing is exit 5.
        let steer = ProtoError::unsupported("x").with_unsupported_feature("steer_mid_turn");
        assert_eq!(mapped(&steer, false), None);
    }

    /// A busy session too: the daemon's code, and the words of the text form.
    #[test]
    fn every_other_error_is_one_json_line_with_exit_1() {
        use fleet_client::ClientError;
        let daemon = |error| anyhow::Error::new(ClientError::Daemon(error)).context("send turn");
        let timeout = |method| {
            let after = std::time::Duration::from_secs(600);
            anyhow::Error::new(ClientError::Timeout { method, after })
        };
        let unknown_result = "`send_turn` timed out after 600s. The result is unknown. The request may still run in Fleet.";
        for (error, code, message) in [
            (
                daemon(ProtoError::conflict("busy")),
                "conflict",
                "send turn: Conflict: busy",
            ),
            (
                daemon(ProtoError::invalid_request(
                    "m\u{1b}[31m\u{9b}\nsecond line",
                )),
                "invalid_request",
                "send turn: InvalidRequest: m\u{1b}[31m\u{9b}\nsecond line",
            ),
            (timeout("send_turn"), "timeout", unknown_result),
            (
                timeout("handshake"),
                "unknown",
                "`handshake` timed out after 600s",
            ),
            (anyhow::anyhow!("no such file"), "unknown", "no such file"),
        ] {
            let (exit, line) = super::report(&error, true, true);
            let line = line.expect("a line");
            assert_eq!(exit, 1);
            assert!(!line.chars().any(char::is_control), "{line:?}");
            assert_eq!(
                serde_json::from_str::<Value>(&line).expect("JSON"),
                json!({"code": code, "message": message})
            );
            let text = super::safe_lines(&format!("fleet: {message}"));
            assert_eq!(super::report(&error, false, true), (1, Some(text)));
        }
    }
}
