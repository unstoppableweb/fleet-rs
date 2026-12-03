//! Machine-local desktop targets. Detection and launch run only on the background
//! executor; tests/headless install a fake and never reach the OS launcher.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use gpui::{Image, ImageFormat};

/// An installed target, with its bundle icon when it can be read.
#[derive(Clone, Debug)]
pub struct Target {
    /// Stable preference key (Canopy's target id).
    pub id: &'static str,
    /// The application's name.
    pub name: &'static str,
    /// The detected bundle; launch never accepts an arbitrary command.
    pub path: PathBuf,
    /// The actual installed application's icon, not an invented mark.
    pub icon: Option<Arc<Image>>,
}

/// The OS boundary. Implementations are called off the UI thread.
pub trait DesktopApps: std::fmt::Debug + Send + Sync + 'static {
    /// Detects installed applications. No applications are launched.
    fn detect(&self) -> Vec<Target>;
    /// Opens an installed target at `cwd`.
    ///
    /// # Errors
    ///
    /// Returns `Unavailable` if it disappeared, or the launch failure.
    fn launch(&self, target: &Target, cwd: &Path) -> Result<(), LaunchError>;
}

/// What the user can recover from when opening an app.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// The remembered application was uninstalled.
    #[error("This application is no longer installed. Choose another application.")]
    Unavailable,
    /// The OS refused to launch it.
    #[error("{0}")]
    Failed(String),
}

/// The bounded, event-driven state shared by every worktree page.
#[derive(Default, Debug)]
pub struct OpenIn {
    /// The installed targets, detected once and refreshed when the menu opens.
    pub targets: Vec<Target>,
    /// A detection request is outstanding.
    pub loading: bool,
    /// A launch request is outstanding (prevents duplicate clicks).
    pub launching: bool,
    pub(crate) desktop: Option<Arc<dyn DesktopApps>>,
}

impl OpenIn {
    /// Installs an OS implementation or a fake; no detection or launch occurs here.
    #[must_use]
    pub fn new(desktop: Arc<dyn DesktopApps>) -> Self {
        Self {
            desktop: Some(desktop),
            ..Self::default()
        }
    }

    /// A missing, unknown or uninstalled remembered target opens the menu.
    #[must_use]
    pub fn preferred(&self, last: Option<&str>) -> Option<&Target> {
        let id = last?;
        self.targets.iter().find(|target| target.id == id)
    }
}

struct Candidate {
    id: &'static str,
    name: &'static str,
    bundle: &'static str,
    system: bool,
    user: bool,
}

// Canopy main/lib/app-detection.ts:30-216. Keep ids, labels and bundle search
// order aligned; the GUI is macOS first (ARCHITECTURE §13).
const CANDIDATES: &[Candidate] = &[
    Candidate {
        id: "finder",
        name: "Finder",
        bundle: "/System/Library/CoreServices/Finder.app",
        system: true,
        user: false,
    },
    Candidate {
        id: "vscode",
        name: "VS Code",
        bundle: "Visual Studio Code.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "cursor",
        name: "Cursor",
        bundle: "Cursor.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "sublime-text",
        name: "Sublime Text",
        bundle: "Sublime Text.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "xcode",
        name: "Xcode",
        bundle: "Xcode.app",
        system: false,
        user: false,
    },
    Candidate {
        id: "webstorm",
        name: "WebStorm",
        bundle: "WebStorm.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "intellij-idea",
        name: "IntelliJ IDEA",
        bundle: "IntelliJ IDEA.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "terminal",
        name: "Terminal",
        bundle: "/System/Applications/Utilities/Terminal.app",
        system: true,
        user: false,
    },
    Candidate {
        id: "iterm2",
        name: "iTerm2",
        bundle: "iTerm.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "cmux",
        name: "cmux",
        bundle: "cmux.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "ghostty",
        name: "Ghostty",
        bundle: "Ghostty.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "warp",
        name: "Warp",
        bundle: "Warp.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "alacritty",
        name: "Alacritty",
        bundle: "Alacritty.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "kitty",
        name: "Kitty",
        bundle: "kitty.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "sourcetree",
        name: "Sourcetree",
        bundle: "Sourcetree.app",
        system: false,
        user: true,
    },
    Candidate {
        id: "fork",
        name: "Fork",
        bundle: "Fork.app",
        system: false,
        user: true,
    },
];

fn detect_with(home: Option<&Path>, mut installed: impl FnMut(&Path) -> bool) -> Vec<Target> {
    CANDIDATES
        .iter()
        .filter_map(|candidate| {
            let global = if candidate.system {
                PathBuf::from(candidate.bundle)
            } else {
                Path::new("/Applications").join(candidate.bundle)
            };
            let path = if installed(&global) {
                global
            } else if candidate.user {
                let user = home?.join("Applications").join(candidate.bundle);
                if !installed(&user) {
                    return None;
                }
                user
            } else {
                return None;
            };
            Some(Target {
                id: candidate.id,
                name: candidate.name,
                path,
                icon: None,
            })
        })
        .collect()
}

/// Native application discovery and launch. Only the real app installs it.
#[derive(Default, Debug)]
pub struct NativeApps;

impl DesktopApps for NativeApps {
    fn detect(&self) -> Vec<Target> {
        if !cfg!(target_os = "macos") {
            return Vec::new();
        }
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let mut targets = detect_with(home.as_deref(), Path::is_dir);
        for target in &mut targets {
            target.icon = bundle_icon(&target.path);
        }
        targets
    }

    fn launch(&self, target: &Target, cwd: &Path) -> Result<(), LaunchError> {
        if !cfg!(target_os = "macos") || !target.path.is_dir() {
            return Err(LaunchError::Unavailable);
        }
        if !cwd.is_absolute() || !cwd.is_dir() {
            return Err(LaunchError::Failed(
                "The worktree directory is no longer available.".into(),
            ));
        }
        let spec = launch_spec(target, cwd);
        let status = std::process::Command::new(spec.program)
            .args(&spec.args)
            .current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map_err(|error| LaunchError::Failed(error.to_string()))?;
        if status.success() {
            Ok(())
        } else {
            Err(LaunchError::Failed(format!(
                "Could not open {} ({status}).",
                target.name
            )))
        }
    }
}

struct LaunchSpec {
    program: &'static str,
    args: Vec<std::ffi::OsString>,
}

fn launch_spec(target: &Target, cwd: &Path) -> LaunchSpec {
    // Argument vectors preserve spaces, quotes, shell syntax and non-UTF8 paths.
    let mut args = vec!["-a".into(), target.path.as_os_str().to_owned()];
    match target.id {
        "ghostty" => {
            args.extend(["-n".into(), "--args".into()]);
            let mut directory = std::ffi::OsString::from("--working-directory=");
            directory.push(cwd);
            args.push(directory);
        }
        "alacritty" | "kitty" => {
            args.push("-n".into());
            args.push("--args".into());
            args.push(
                if target.id == "kitty" {
                    "--directory"
                } else {
                    "--working-directory"
                }
                .into(),
            );
            args.push(cwd.as_os_str().to_owned());
        }
        _ => args.push(cwd.as_os_str().to_owned()),
    }
    LaunchSpec {
        program: "/usr/bin/open",
        args,
    }
}

fn bundle_icon(bundle: &Path) -> Option<Arc<Image>> {
    // Canopy extracts CFBundleIconFile through defaults + sips. The temporary
    // conversion is removed immediately; icons live only in this app's catalog.
    let output = std::process::Command::new("/usr/bin/defaults")
        .args([
            std::ffi::OsStr::new("read"),
            bundle.join("Contents/Info.plist").as_os_str(),
            std::ffi::OsStr::new("CFBundleIconFile"),
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut name = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    if !Path::new(&name)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("icns"))
    {
        name.push_str(".icns");
    }
    let source = bundle.join("Contents/Resources").join(name);
    #[allow(
        clippy::disallowed_methods,
        reason = "icon conversion writes only a normal PNG to this directory"
    )]
    let dir = tempfile::Builder::new()
        .prefix("fleet-app-icon-")
        .tempdir()
        .ok()?;
    let dest = dir.path().join("icon.png");
    let status = std::process::Command::new("/usr/bin/sips")
        .args(["-s", "format", "png", "-Z", "64"])
        .arg(source)
        .arg("--out")
        .arg(&dest)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .ok()?;
    if !status.success() {
        return None;
    }
    Some(Arc::new(Image::from_bytes(
        ImageFormat::Png,
        std::fs::read(dest).ok()?,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detection_uses_canopys_paths_labels_and_first_installed_bundle() {
        let home = Path::new("/home/test");
        let installed = [
            "/Applications/Cursor.app",
            "/home/test/Applications/Cursor.app",
            "/home/test/Applications/Visual Studio Code.app",
            "/System/Library/CoreServices/Finder.app",
            "/home/test/Applications/Xcode.app",
        ];
        let apps = detect_with(Some(home), |path| {
            installed.iter().any(|p| path == Path::new(p))
        });
        assert_eq!(
            apps.iter()
                .map(|app| (app.id, app.name))
                .collect::<Vec<_>>(),
            [
                ("finder", "Finder"),
                ("vscode", "VS Code"),
                ("cursor", "Cursor")
            ]
        );
        assert_eq!(apps[2].path, Path::new("/Applications/Cursor.app"));
        assert!(detect_with(Some(home), |_| false).is_empty());
        assert!(detect_with(None, |_| false).is_empty());
        assert_eq!(CANDIDATES.len(), 16);
    }

    #[test]
    fn last_pick_falls_back_to_menu_until_present() {
        let targets = detect_with(None, |path| path == Path::new("/Applications/Cursor.app"));
        let apps = OpenIn {
            targets,
            ..OpenIn::default()
        };
        assert!(apps.preferred(None).is_none());
        assert!(apps.preferred(Some("future-app")).is_none());
        assert!(apps.preferred(Some("vscode")).is_none());
        assert_eq!(apps.preferred(Some("cursor")).map(|a| a.id), Some("cursor"));
    }

    #[test]
    fn launch_arguments_preserve_the_directory_and_terminal_options() {
        let cwd = Path::new("/tmp/a 'quoted' $(touch surprise); directory");
        for target in detect_with(None, |_| true) {
            let spec = launch_spec(&target, cwd);
            assert_eq!(spec.program, "/usr/bin/open");
            assert_eq!(spec.args[0], "-a");
            assert_eq!(spec.args[1], target.path);
            let mut ghostty_directory = std::ffi::OsString::from("--working-directory=");
            ghostty_directory.push(cwd);
            let directory = if target.id == "ghostty" {
                ghostty_directory
            } else {
                cwd.as_os_str().to_owned()
            };
            assert_eq!(spec.args.last(), Some(&directory));
            assert_eq!(
                spec.args.iter().any(|a| a == "--args"),
                matches!(target.id, "ghostty" | "alacritty" | "kitty")
            );
        }
    }
}
