//! Environment rules shared by Fleet and the adapters that merge agent edits.

use std::ffi::OsStr;
use std::path::Path;

/// Prefix of the retired Fleet build-slot variables.
pub const OLD_SLOT_PREFIX: &str = "FLEET_BUILD_SLOT";

/// Names set by the former Fleet build guard.
pub const OLD_SLOT_VARS: &[&str] = &[
    "FLEET_BUILD_SLOTS",
    "FLEET_BUILD_SLOT_DIR",
    "FLEET_BUILD_SLOT_HELD",
];

/// Per-build variables that must not leak from the parent or a shell profile.
pub const STALE_VARS: &[&str] = &[
    "CARGO",
    "FERRIC_SHIM_DEPTH",
    "FERRIC_SHIM_CHAIN",
    "FERRIC_BUILD_TOKEN",
    "FERRIC_SLOT_HELD",
];

/// Owner settings that remain eligible for inheritance by guarded agents.
pub const OWNER_VARS: &[&str] = &[
    "FERRIC_REAL_CARGO",
    "FERRIC_SPACE_FLOORS",
    "FERRIC_PRUNE_SWEEP",
    "FERRIC_KACHE",
];

fn is_reserved_var_exact(name: &str) -> bool {
    name.starts_with(OLD_SLOT_PREFIX)
        || STALE_VARS.contains(&name)
        || OWNER_VARS.contains(&name)
        || matches!(
            name,
            "PATH" | "FERRIC_HOME" | "CLAUDE_ENV_FILE" | "CARGO_BUILD_JOBS" | "CARGO_INCREMENTAL"
        )
}

/// Names owned by the build environment, not available as gateway credentials.
pub fn reserved_var(name: &str) -> bool {
    #[cfg(windows)]
    {
        let upper = name.to_ascii_uppercase();
        is_reserved_var_exact(&upper)
    }
    #[cfg(not(windows))]
    {
        is_reserved_var_exact(name)
    }
}

/// Whether the entry names Fleet's former shim directory.
pub fn old_shim(entry: &Path) -> bool {
    entry.ends_with("build-guard/bin")
        || entry
            .canonicalize()
            .is_ok_and(|resolved| resolved.ends_with("build-guard/bin"))
}

/// Remove retired shim entries without changing a clean `PATH`.
pub fn retired_path_edit(path: &OsStr) -> Option<(String, Option<String>)> {
    let mut entries: Vec<_> = std::env::split_paths(path).collect();
    let count = entries.len();
    entries.retain(|entry| !old_shim(entry));
    (entries.len() != count).then(|| {
        let path = std::env::join_paths(entries)
            .ok()
            .and_then(|path| path.into_string().ok())
            .filter(|path| !path.is_empty());
        ("PATH".to_owned(), path)
    })
}

/// Whether the entry is an absolute executable-search directory name.
pub fn valid_path_entry(entry: &Path) -> bool {
    entry.is_absolute()
        && !old_shim(entry)
        && entry
            .to_str()
            .is_some_and(|entry| !entry.chars().any(char::is_control))
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_reserved_build_vars_use_ascii_case_matching() {
        for reserved in [
            "Ferric_Home",
            "fleet_build_slot_x",
            "path",
            "ferric_real_cargo",
            "Cargo_Build_Jobs",
        ] {
            assert!(reserved_var(reserved), "{reserved}");
        }
        for allowed in [
            "CUSTOM_GATEWAY_TOKEN",
            "FERRIC_EXTRA",
            "PATH_CUSTOM",
            "FLEET_BUILD_\u{017f}LOT_1",
            "FERRIC_\u{212a}ACHE",
            "FERRIC_\u{00df}PACE_FLOORS",
        ] {
            assert!(!reserved_var(allowed), "{allowed}");
        }
    }
}
