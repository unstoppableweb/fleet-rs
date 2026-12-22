//! The app's own preferences: what the Settings page's General section
//! changes and keeps between launches.
//!
//! They are the GUI's, not the daemon's: a small JSON file next to the data
//! root (`$FLEET_HOME/gui.json`). A launch flag or an environment variable
//! always wins over the file (see [`Locks`]), and the page says so where it
//! does. Pure Rust: no GPUI.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::theme::ThemeMode;

/// Name of the preferences file inside the data root.
pub const FILE_NAME: &str = "gui.json";

/// Why the preferences could not be read or written.
#[derive(Debug, thiserror::Error)]
pub enum PrefsError {
    /// The file could not be read or written.
    #[error("{path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// What the OS said.
        source: std::io::Error,
    },
    /// The file is not the JSON this app writes.
    #[error("{path} is not a valid preferences file: {source}")]
    Parse {
        /// The file.
        path: PathBuf,
        /// What was wrong.
        source: serde_json::Error,
    },
}

/// How the sidebar lists worktrees a session created (side worktrees).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideWorktrees {
    /// Every worktree is its own row under the project.
    #[default]
    Off,
    /// Each one under the worktree its creator worked in.
    Nested,
    /// Each one directly under the top worktree of its creation chain.
    Flat,
}

/// The choice of palette, as written to the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemePref {
    /// Follow the OS appearance.
    System,
    /// Always dark.
    Dark,
    /// Always light.
    Light,
}

impl From<ThemePref> for ThemeMode {
    fn from(pref: ThemePref) -> Self {
        match pref {
            ThemePref::System => Self::System,
            ThemePref::Dark => Self::Dark,
            ThemePref::Light => Self::Light,
        }
    }
}

impl From<ThemeMode> for ThemePref {
    fn from(mode: ThemeMode) -> Self {
        match mode {
            ThemeMode::System => Self::System,
            ThemeMode::Dark => Self::Dark,
            ThemeMode::Light => Self::Light,
        }
    }
}

/// What the user chose in Settings. A field the user never touched is absent,
/// so a default that changes in a later release still reaches them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Prefs {
    /// The palette.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<ThemePref>,
    /// Hold still: no animation anywhere.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reduce_motion: Option<bool>,
    /// Offer the scripted `fake` harness in the pickers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dev_harnesses: Option<bool>,
    /// The last successfully opened desktop application, by stable target id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_open_app: Option<String>,
    /// Main window geometry and mode on this machine.
    #[serde(
        default,
        deserialize_with = "window_or_none",
        skip_serializing_if = "Option::is_none"
    )]
    pub window: Option<crate::window_state::SavedWindow>,
    /// How the sidebar lists worktrees a session created (default off).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side_worktrees: Option<SideWorktrees>,
    /// The earlier on/off form of [`Self::side_worktrees`] (on was today's
    /// `flat`): read when that is absent, and dropped once it is chosen.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_side_worktrees: Option<bool>,
    /// The worktree groups this user collapsed in the sidebar (a view, not
    /// the group's shared metadata), at most [`MAX_COLLAPSED_GROUPS`].
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub collapsed_groups: Vec<fleet_core::WorktreeGroupId>,
}

/// Most collapsed groups remembered in `gui.json`.
pub const MAX_COLLAPSED_GROUPS: usize = 1024;

// Opportunistic geometry must not invalidate the user's General preferences.
fn window_or_none<'de, D>(
    deserializer: D,
) -> Result<Option<crate::window_state::SavedWindow>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

/// Where the preferences live under data root `home`.
#[must_use]
pub fn path_in(home: &Path) -> PathBuf {
    home.join(FILE_NAME)
}

impl Prefs {
    /// Reads the file; a missing file is the defaults.
    ///
    /// # Errors
    ///
    /// [`PrefsError`] when the file exists but cannot be read or parsed.
    pub fn load(path: &Path) -> Result<Self, PrefsError> {
        #[cfg(windows)]
        let raw = read_prefs_bytes(path);
        #[cfg(not(windows))]
        let raw = std::fs::read(path);
        match raw {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|source| PrefsError::Parse {
                path: path.to_owned(),
                source,
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(source) => Err(PrefsError::Io {
                path: path.to_owned(),
                source,
            }),
        }
    }

    /// Reads the file, falling back to the defaults (and saying why in the
    /// log) when it is unreadable: a broken preferences file must not stop
    /// the app, and the next save replaces it.
    #[must_use]
    pub fn load_or_default(path: &Path) -> Self {
        Self::load(path).unwrap_or_else(|error| {
            tracing::warn!(%error, "ignoring the preferences file");
            Self::default()
        })
    }

    /// Writes the file atomically (a temporary file, then a rename), so a
    /// crash never leaves half a file.
    ///
    /// # Errors
    ///
    /// [`PrefsError::Io`] when the data root cannot be written.
    pub fn save(&self, path: &Path) -> Result<(), PrefsError> {
        let io = |source| PrefsError::Io {
            path: path.to_owned(),
            source,
        };
        let json = serde_json::to_vec_pretty(self).map_err(|source| PrefsError::Parse {
            path: path.to_owned(),
            source,
        })?;
        #[cfg(windows)]
        {
            save_atomic_windows(path, &json).map_err(io)
        }
        #[cfg(not(windows))]
        {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir).map_err(io)?;
            }
            let tmp = path.with_extension("json.tmp");
            std::fs::write(&tmp, json).map_err(io)?;
            std::fs::rename(&tmp, path).map_err(io)
        }
    }
}

#[cfg(all(test, windows))]
type LoadRetryHook = Box<dyn FnMut(usize)>;

#[cfg(all(test, windows))]
std::thread_local! {
    static ON_LOAD_RETRY: std::cell::RefCell<Option<LoadRetryHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(windows)]
fn read_prefs_bytes(path: &Path) -> std::io::Result<Vec<u8>> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    fleet_core::win_fs::retry_sharing_until(
        deadline,
        || std::fs::read(path),
        |attempt| {
            #[cfg(test)]
            ON_LOAD_RETRY.with(|hook| {
                if let Some(cb) = hook.borrow_mut().as_mut() {
                    cb(attempt);
                }
            });
            #[cfg(not(test))]
            let _ = attempt;
        },
    )
}

#[cfg(windows)]
fn save_atomic_windows(path: &Path, json: &[u8]) -> std::io::Result<()> {
    use std::ffi::OsStr;
    use std::io::Write as _;
    use std::os::windows::ffi::OsStrExt as _;

    if path
        .as_os_str()
        .encode_wide()
        .last()
        .is_some_and(|u| u == u16::from(b'\\') || u == u16::from(b'/'))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "preferences path has trailing separator",
        ));
    }
    let abs = std::path::absolute(path)?;
    let Some(parent_path) = abs.parent() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "preferences path has no parent",
        ));
    };
    fleet_core::win_ipc_acl::ensure_private_dir(parent_path)?;
    let (parent_pin, leaf) = fleet_core::win_fs::open_parent_and_leaf_no_follow(&abs)?;
    let tmp_name = format!(".prefs-{}.tmp", uuid::Uuid::new_v4().simple());
    let mut tmp = fleet_core::win_ipc_acl::create_private_file_new_in(
        parent_pin.dir(),
        OsStr::new(&tmp_name),
    )?;
    if let Err(err) = tmp.write_all(json).and_then(|()| tmp.sync_all()) {
        return Err(fleet_core::win_fs::delete_handle_on_error(&tmp, err));
    }
    if let Err(err) = fleet_core::win_fs::retry_sharing_with(
        || fleet_core::win_fs::rename_handle_to(&tmp, parent_pin.dir(), &leaf, true),
        |_| {},
    ) {
        return Err(fleet_core::win_fs::delete_handle_on_error(&tmp, err));
    }
    Ok(())
}

/// What the launch flags and the environment fix, so a preference they
/// override is shown as the value in force, with the reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Locks {
    /// `--theme` was given.
    pub theme: bool,
    /// `FLEET_REDUCE_MOTION` is set; the value it forces.
    pub reduce_motion: Option<bool>,
    /// `--dev-harnesses` or `FLEET_GUI_DEV_HARNESSES` switches it on (or this
    /// is a demo, which always offers it).
    pub dev_harnesses: bool,
}

impl Locks {
    /// Reads the environment value of `FLEET_REDUCE_MOTION`: set and not `0`
    /// forces it on, `0` forces it off, unset forces nothing.
    #[must_use]
    pub fn reduce_motion_from_env(value: Option<&std::ffi::OsStr>) -> Option<bool> {
        value.map(|v| v != "0")
    }
}

/// The values in force: the preferences, with every lock applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Effective {
    /// The palette to start in.
    pub theme: ThemeMode,
    /// Whether animation is off.
    pub reduce_motion: bool,
    /// Whether the scripted harness is offered.
    pub dev_harnesses: bool,
    /// How side worktrees are listed.
    pub side_worktrees: SideWorktrees,
}

impl Effective {
    /// Resolves `prefs` under `locks`. `flag_theme` is the palette the
    /// command line asked for (used only when [`Locks::theme`]).
    #[must_use]
    pub fn resolve(prefs: &Prefs, locks: Locks, flag_theme: ThemeMode) -> Self {
        Self {
            theme: if locks.theme {
                flag_theme
            } else {
                prefs.theme.map_or(ThemeMode::default(), ThemeMode::from)
            },
            reduce_motion: locks.reduce_motion.or(prefs.reduce_motion).unwrap_or(false),
            dev_harnesses: locks.dev_harnesses || prefs.dev_harnesses.unwrap_or(false),
            side_worktrees: prefs
                .side_worktrees
                .or(prefs.group_side_worktrees.map(|on| {
                    if on {
                        SideWorktrees::Flat
                    } else {
                        SideWorktrees::Off
                    }
                }))
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;

    #[test]
    fn a_missing_file_is_the_defaults_and_a_saved_one_reads_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = path_in(dir.path());
        assert_eq!(
            Prefs::load(&path).expect("missing is fine"),
            Prefs::default()
        );
        let prefs = Prefs {
            theme: Some(ThemePref::Light),
            reduce_motion: Some(true),
            dev_harnesses: None,
            window: None,
            last_open_app: None,
            side_worktrees: None,
            group_side_worktrees: None,
            collapsed_groups: Vec::new(),
        };
        prefs.save(&path).expect("save");
        assert_eq!(Prefs::load(&path).expect("load"), prefs);
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(
            !text.contains("dev_harnesses"),
            "untouched stays absent: {text}"
        );
        assert!(
            !path.with_extension("json.tmp").exists(),
            "no temp left over"
        );
    }

    #[test]
    fn a_broken_file_falls_back_and_the_next_save_replaces_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = path_in(dir.path());
        std::fs::write(&path, "{not json").expect("write");
        assert!(Prefs::load(&path).is_err());
        assert_eq!(Prefs::load_or_default(&path), Prefs::default());
        Prefs::default().save(&path).expect("save");
        assert!(Prefs::load(&path).is_ok());
    }

    #[test]
    fn malformed_or_newer_window_state_preserves_general_preferences_on_save() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = path_in(dir.path());
        let expected = Prefs {
            theme: Some(ThemePref::Light),
            reduce_motion: Some(true),
            dev_harnesses: Some(true),
            window: None,
            last_open_app: None,
            side_worktrees: None,
            group_side_worktrees: None,
            collapsed_groups: Vec::new(),
        };
        let windows = [
            serde_json::json!("broken"),
            serde_json::json!({"normal": "bad"}),
            serde_json::json!({
                "normal": {"x": 80, "y": 90, "width": 1024, "height": 728},
                "mode": "future_mode", "display": null,
            }),
            serde_json::Value::Null,
        ];
        for window in windows {
            let mut file = serde_json::to_value(&expected).expect("serialize preferences");
            file["window"] = window;
            std::fs::write(&path, serde_json::to_vec(&file).expect("JSON")).expect("write");
            let mut loaded = Prefs::load(&path).expect("bad geometry must not fail preferences");
            assert_eq!(loaded, expected);
            // Model the next close/move writing usable geometry over the bad value.
            loaded.window = Some(
                serde_json::from_value(serde_json::json!({
                    "normal": {"x": 80, "y": 90, "width": 1024, "height": 728},
                    "mode": "windowed", "display": null,
                }))
                .expect("usable geometry"),
            );
            loaded.save(&path).expect("save new geometry");
            let reloaded = Prefs::load(&path).expect("reload");
            assert_eq!(reloaded, loaded);
            assert_eq!(reloaded.theme, expected.theme);
            assert_eq!(reloaded.reduce_motion, expected.reduce_motion);
            assert_eq!(reloaded.dev_harnesses, expected.dev_harnesses);
        }
    }

    #[test]
    fn a_newer_files_unknown_keys_do_not_stop_the_app() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = path_in(dir.path());
        std::fs::write(&path, r#"{"theme":"dark","sidebar":{"width":300}}"#).expect("write");
        assert_eq!(
            Prefs::load(&path).expect("load").theme,
            Some(ThemePref::Dark)
        );
    }

    #[test]
    fn flags_and_the_environment_win_over_the_file() {
        let prefs = Prefs {
            theme: Some(ThemePref::Light),
            reduce_motion: Some(true),
            dev_harnesses: Some(false),
            window: None,
            last_open_app: None,
            side_worktrees: None,
            group_side_worktrees: None,
            collapsed_groups: Vec::new(),
        };
        let free = Effective::resolve(&prefs, Locks::default(), ThemeMode::Dark);
        assert_eq!(
            free,
            Effective {
                theme: ThemeMode::Light,
                reduce_motion: true,
                dev_harnesses: false,
                side_worktrees: SideWorktrees::Off,
            }
        );
        let locked = Locks {
            theme: true,
            reduce_motion: Some(false),
            dev_harnesses: true,
        };
        assert_eq!(
            Effective::resolve(&prefs, locked, ThemeMode::System),
            Effective {
                theme: ThemeMode::System,
                reduce_motion: false,
                dev_harnesses: true,
                side_worktrees: SideWorktrees::Off,
            }
        );
    }

    #[test]
    fn the_motion_variable_reads_as_the_app_always_has() {
        let var = |v: &str| Locks::reduce_motion_from_env(Some(std::ffi::OsStr::new(v)));
        assert_eq!(var("1"), Some(true));
        assert_eq!(var("0"), Some(false));
        assert_eq!(Locks::reduce_motion_from_env(None), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_save_replaces_existing_file_and_cleans_up_on_error() {
        use std::io::Read as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let nested = dir.path().join("nested").join("home");
        let path = path_in(&nested);
        let first = Prefs {
            theme: Some(ThemePref::Dark),
            ..Prefs::default()
        };
        first.save(&path).expect("initial save");
        let file = std::fs::File::open(&path).expect("open saved file");
        fleet_core::win_ipc_acl::verify_private_handle(&file, false).expect("private file DACL");

        // Replacing while a reader holds the previous file open keeps the
        // reader on the prior bytes while new reads see the updated file.
        let second = Prefs {
            theme: Some(ThemePref::Light),
            reduce_motion: Some(true),
            ..Prefs::default()
        };
        second.save(&path).expect("replace while open for reading");
        assert_eq!(Prefs::load(&path).expect("reload updated"), second);
        let mut prior = String::new();
        let mut reader = file;
        reader
            .read_to_string(&mut prior)
            .expect("read prior handle");
        assert_eq!(
            serde_json::from_str::<Prefs>(&prior).expect("parse prior"),
            first
        );
        drop(reader);

        let left_tmp = |parent: &Path| {
            std::fs::read_dir(parent)
                .expect("read dir")
                .filter_map(Result::ok)
                .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
                .count()
        };
        assert_eq!(left_tmp(&nested), 0, "no temp file remains after replace");

        // When the target is an existing directory, save fails and removes its
        // temporary file without leaving leftovers behind.
        let dir_target = nested.join("as-dir.json");
        std::fs::create_dir(&dir_target).expect("create blocking directory");
        assert!(matches!(
            second.save(&dir_target),
            Err(PrefsError::Io { .. })
        ));
        assert_eq!(left_tmp(&nested), 0, "no temp file remains after error");

        // Trailing-separator paths are refused before touching directory ACLs.
        let trailing = PathBuf::from(format!("{}\\", dir.path().join("untouched").display()));
        match second.save(&trailing) {
            Err(PrefsError::Io { source, .. }) => {
                assert_eq!(source.kind(), std::io::ErrorKind::InvalidInput);
            }
            other => panic!("expected invalid-input error, got {other:?}"),
        }
        assert!(!dir.path().join("untouched").exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_load_retries_past_exclusive_sharing_violation() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, mpsc};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = path_in(dir.path());
        let expected = Prefs {
            theme: Some(ThemePref::Light),
            reduce_motion: Some(true),
            ..Prefs::default()
        };
        expected.save(&path).expect("save prefs");

        let exclusive = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&path)
            .expect("open exclusive handle");
        let (release_tx, release_rx) = mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _ = release_rx.recv();
            drop(exclusive);
        });

        let retries = Arc::new(AtomicUsize::new(0));
        let retries_cb = Arc::clone(&retries);
        ON_LOAD_RETRY.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |attempt| {
                retries_cb.fetch_add(1, Ordering::AcqRel);
                if attempt == 1 {
                    let _ = release_tx.send(());
                }
            }));
        });
        let loaded = Prefs::load_or_default(&path);
        ON_LOAD_RETRY.with(|hook| {
            *hook.borrow_mut() = None;
        });
        holder.join().expect("holder thread");

        assert!(
            retries.load(Ordering::Acquire) >= 1,
            "load must retry across sharing violation"
        );
        assert_eq!(loaded, expected);
    }
}
