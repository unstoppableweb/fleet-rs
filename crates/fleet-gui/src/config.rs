//! Command-line configuration.

use std::path::PathBuf;
use std::time::Duration;

use crate::theme::ThemeMode;

/// Usage text.
pub const USAGE: &str = "\
fleet-gui - the fleet desktop app (opens a window: for humans)

AGENTS AND CI: do not run this binary. Use the headless tools instead:
    cargo run --release --features headless --example headless_shots
    cargo run --release --features headless --example headless_bench

USAGE:
    fleet-gui [OPTIONS]

OPTIONS:
    --demo <N>              no daemon: generate ~N sessions (10 per worktree, 20 worktrees
                            per project) and a synthetic event stream
    --events-per-sec <N>    synthetic event rate in demo mode (default 2000)
    --home <PATH>           fleet data root (default: $FLEET_HOME, then ~/.fleet); the app's
                            own preferences are kept in gui.json there
    --theme <MODE>          dark (default), light or system (wins over Settings > General)
    --collapsed             start with every project collapsed
    --dev-harnesses         also offer the scripted `fake` harness in the harness pickers
                            (hidden by default; also FLEET_GUI_DEV_HARNESSES=1; always on
                            in --demo)
    --select <ROW>          select this row index at startup
    --exit-after <SECS>     quit after SECS seconds, logging whole-run frame statistics
    -h, --help              print this help
";

/// Parsed command line.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// Demo mode with this many sessions.
    pub demo: Option<usize>,
    /// Synthetic event rate.
    pub events_per_sec: u32,
    /// Explicit data root.
    pub home: Option<PathBuf>,
    /// Palette.
    pub theme: ThemeMode,
    /// Whether `--theme` was given: it then wins over the saved preference.
    pub theme_explicit: bool,
    /// Start collapsed.
    pub collapsed: bool,
    /// Quit after this long.
    pub exit_after: Option<Duration>,
    /// Row to select at startup.
    pub select: Option<usize>,
    /// Offer the scripted `fake` harness in pickers (`--dev-harnesses`).
    pub dev_harnesses: bool,
}

/// Name of the environment variable that does what `--dev-harnesses` does.
pub const DEV_HARNESSES_ENV: &str = "FLEET_GUI_DEV_HARNESSES";

/// Whether the value of [`DEV_HARNESSES_ENV`] switches the option on: any
/// value but empty or `0`.
#[must_use]
pub fn dev_harnesses_from_env(value: Option<&std::ffi::OsStr>) -> bool {
    value.is_some_and(|v| !v.is_empty() && v != "0")
}

impl Default for Config {
    fn default() -> Self {
        Self {
            demo: None,
            events_per_sec: 2_000,
            home: None,
            theme: ThemeMode::default(),
            theme_explicit: false,
            collapsed: false,
            exit_after: None,
            select: None,
            dev_harnesses: false,
        }
    }
}

/// What the command line asked for.
#[derive(Debug, Clone, PartialEq)]
pub enum Parsed {
    /// Run the app.
    Run(Config),
    /// Print usage and exit.
    Help,
}

impl Config {
    /// Parses arguments (without the program name).
    pub fn parse<I: IntoIterator<Item = String>>(args: I) -> Result<Parsed, String> {
        let mut config = Self::default();
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
            match arg.as_str() {
                "-h" | "--help" => return Ok(Parsed::Help),
                "--demo" => {
                    let v = value("--demo")?;
                    config.demo = Some(
                        v.parse()
                            .map_err(|_| format!("--demo: not a number: {v}"))?,
                    );
                }
                "--events-per-sec" => {
                    let v = value("--events-per-sec")?;
                    config.events_per_sec = v
                        .parse()
                        .map_err(|_| format!("--events-per-sec: not a number: {v}"))?;
                }
                "--home" => config.home = Some(PathBuf::from(value("--home")?)),
                "--theme" => {
                    let v = value("--theme")?;
                    config.theme = ThemeMode::parse(&v)
                        .ok_or_else(|| format!("--theme: expected dark|light|system, got {v}"))?;
                    config.theme_explicit = true;
                }
                "--collapsed" => config.collapsed = true,
                "--dev-harnesses" => config.dev_harnesses = true,
                "--select" => {
                    let v = value("--select")?;
                    config.select = Some(
                        v.parse()
                            .map_err(|_| format!("--select: not a number: {v}"))?,
                    );
                }
                "--exit-after" => {
                    let v = value("--exit-after")?;
                    let secs: f64 = v
                        .parse()
                        .map_err(|_| format!("--exit-after: not a number: {v}"))?;
                    config.exit_after = Some(Duration::from_secs_f64(secs.max(0.0)));
                }
                other => return Err(format!("unknown argument: {other}")),
            }
        }
        Ok(Parsed::Run(config))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Parsed, String> {
        Config::parse(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn defaults_and_flags() {
        assert_eq!(parse(&[]), Ok(Parsed::Run(Config::default())));
        let Ok(Parsed::Run(c)) =
            parse(&["--demo", "10000", "--theme", "light", "--exit-after", "10"])
        else {
            panic!("parse failed");
        };
        assert_eq!(c.demo, Some(10_000));
        assert_eq!(c.theme, ThemeMode::Light);
        assert!(c.theme_explicit, "a flag wins over the saved preference");
        assert!(!Config::default().theme_explicit);
        assert_eq!(c.exit_after, Some(Duration::from_secs(10)));
        assert_eq!(parse(&["--help"]), Ok(Parsed::Help));
    }

    #[test]
    fn the_scripted_harness_is_opt_in_by_flag_or_environment() {
        let Ok(Parsed::Run(plain)) = parse(&[]) else {
            panic!("parse failed");
        };
        assert!(!plain.dev_harnesses, "off unless asked for");
        let Ok(Parsed::Run(dev)) = parse(&["--dev-harnesses"]) else {
            panic!("parse failed");
        };
        assert!(dev.dev_harnesses);
        let var = |v: &str| dev_harnesses_from_env(Some(std::ffi::OsStr::new(v)));
        assert!(var("1") && var("true") && var("yes"));
        assert!(!var("0") && !var(""));
        assert!(!dev_harnesses_from_env(None));
        assert!(USAGE.contains("--dev-harnesses") && USAGE.contains(DEV_HARNESSES_ENV));
    }

    #[test]
    fn errors() {
        assert!(parse(&["--demo"]).is_err());
        assert!(parse(&["--demo", "x"]).is_err());
        assert!(parse(&["--theme", "neon"]).is_err());
        assert!(parse(&["--nope"]).is_err());
    }
}
