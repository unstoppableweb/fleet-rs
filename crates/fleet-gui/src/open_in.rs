//! Machine-local desktop targets. Detection and launch run only on the background
//! executor; tests/headless install a fake and never reach the OS launcher.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use gpui::Image;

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

#[cfg(any(target_os = "macos", test))]
struct Candidate {
    id: &'static str,
    name: &'static str,
    bundle: &'static str,
    system: bool,
    user: bool,
}

// Canopy main/lib/app-detection.ts:30-216. Keep ids, labels and bundle search
// order aligned; the GUI is macOS first (ARCHITECTURE §13).
#[cfg(any(target_os = "macos", test))]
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

#[cfg(any(target_os = "macos", test))]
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

#[cfg(any(target_os = "windows", test))]
#[derive(Clone, Copy)]
enum WinRoot {
    SystemRoot,
    LocalAppData,
    ProgramFiles,
    ProgramFilesX86,
}

#[cfg(any(target_os = "windows", test))]
struct WindowsCandidate {
    id: &'static str,
    name: &'static str,
    paths: &'static [(WinRoot, &'static str)],
    path_exes: &'static [&'static str],
}

#[cfg(any(target_os = "windows", test))]
const WINDOWS_CANDIDATES: &[WindowsCandidate] = &[
    WindowsCandidate {
        id: "explorer",
        name: "File Explorer",
        paths: &[(WinRoot::SystemRoot, "explorer.exe")],
        path_exes: &["explorer.exe"],
    },
    WindowsCandidate {
        id: "vscode",
        name: "VS Code",
        paths: &[
            (
                WinRoot::LocalAppData,
                r"Programs\Microsoft VS Code\Code.exe",
            ),
            (WinRoot::ProgramFiles, r"Microsoft VS Code\Code.exe"),
            (WinRoot::ProgramFilesX86, r"Microsoft VS Code\Code.exe"),
        ],
        path_exes: &["Code.exe"],
    },
    WindowsCandidate {
        id: "cursor",
        name: "Cursor",
        paths: &[
            (WinRoot::LocalAppData, r"Programs\cursor\Cursor.exe"),
            (WinRoot::ProgramFiles, r"Cursor\Cursor.exe"),
        ],
        path_exes: &["Cursor.exe"],
    },
    WindowsCandidate {
        id: "sublime-text",
        name: "Sublime Text",
        paths: &[
            (WinRoot::ProgramFiles, r"Sublime Text\sublime_text.exe"),
            (WinRoot::ProgramFiles, r"Sublime Text 3\sublime_text.exe"),
        ],
        path_exes: &["sublime_text.exe"],
    },
    WindowsCandidate {
        id: "webstorm",
        name: "WebStorm",
        paths: &[
            (
                WinRoot::LocalAppData,
                r"Programs\WebStorm\bin\webstorm64.exe",
            ),
            (WinRoot::LocalAppData, r"Programs\WebStorm\bin\webstorm.exe"),
        ],
        path_exes: &["webstorm64.exe", "webstorm.exe"],
    },
    WindowsCandidate {
        id: "intellij-idea",
        name: "IntelliJ IDEA",
        paths: &[
            (
                WinRoot::LocalAppData,
                r"Programs\IntelliJ IDEA Ultimate\bin\idea64.exe",
            ),
            (
                WinRoot::LocalAppData,
                r"Programs\IntelliJ IDEA Community Edition\bin\idea64.exe",
            ),
            (
                WinRoot::LocalAppData,
                r"Programs\IntelliJ IDEA\bin\idea64.exe",
            ),
        ],
        path_exes: &["idea64.exe"],
    },
    WindowsCandidate {
        id: "windows-terminal",
        name: "Windows Terminal",
        paths: &[(WinRoot::LocalAppData, r"Microsoft\WindowsApps\wt.exe")],
        path_exes: &["wt.exe"],
    },
    WindowsCandidate {
        id: "pwsh",
        name: "PowerShell",
        paths: &[
            (WinRoot::ProgramFiles, r"PowerShell\7\pwsh.exe"),
            (WinRoot::LocalAppData, r"Microsoft\WindowsApps\pwsh.exe"),
        ],
        path_exes: &["pwsh.exe"],
    },
    WindowsCandidate {
        id: "powershell",
        name: "Windows PowerShell",
        paths: &[(
            WinRoot::SystemRoot,
            r"System32\WindowsPowerShell\v1.0\powershell.exe",
        )],
        path_exes: &["powershell.exe"],
    },
    WindowsCandidate {
        id: "alacritty",
        name: "Alacritty",
        paths: &[
            (WinRoot::ProgramFiles, r"Alacritty\alacritty.exe"),
            (WinRoot::LocalAppData, r"Programs\Alacritty\alacritty.exe"),
        ],
        path_exes: &["alacritty.exe"],
    },
    WindowsCandidate {
        id: "wezterm",
        name: "WezTerm",
        paths: &[(WinRoot::ProgramFiles, r"WezTerm\wezterm-gui.exe")],
        path_exes: &["wezterm-gui.exe"],
    },
    WindowsCandidate {
        id: "fork",
        name: "Fork",
        paths: &[(WinRoot::LocalAppData, r"Fork\Fork.exe")],
        path_exes: &["Fork.exe"],
    },
];

#[cfg(any(target_os = "windows", test))]
#[derive(Default)]
struct WindowsEnv {
    system_root: Option<PathBuf>,
    local_app_data: Option<PathBuf>,
    program_files: Option<PathBuf>,
    program_files_x86: Option<PathBuf>,
    path_dirs: Vec<PathBuf>,
}

#[cfg(any(target_os = "windows", test))]
impl WindowsEnv {
    #[cfg(target_os = "windows")]
    fn from_env() -> Self {
        let non_empty = |name: &str| {
            std::env::var_os(name)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        let path_dirs = std::env::var_os("PATH")
            .map(|value| {
                std::env::split_paths(&value)
                    .filter(|dir| dir.is_absolute())
                    .collect()
            })
            .unwrap_or_default();
        Self {
            system_root: non_empty("SystemRoot").or_else(|| non_empty("WINDIR")),
            local_app_data: non_empty("LOCALAPPDATA"),
            program_files: non_empty("ProgramFiles"),
            program_files_x86: non_empty("ProgramFiles(x86)"),
            path_dirs,
        }
    }

    fn root(&self, root: WinRoot) -> Option<&Path> {
        match root {
            WinRoot::SystemRoot => self.system_root.as_deref(),
            WinRoot::LocalAppData => self.local_app_data.as_deref(),
            WinRoot::ProgramFiles => self.program_files.as_deref(),
            WinRoot::ProgramFilesX86 => self.program_files_x86.as_deref(),
        }
    }
}

/// Only native Windows `.exe` binaries are launched — never `.cmd`/`.bat`
/// shims, which route arguments through `cmd.exe`.
#[cfg(any(target_os = "windows", test))]
fn is_native_windows_exe(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
}

#[cfg(any(target_os = "windows", test))]
fn detect_windows_with(env: &WindowsEnv, mut installed: impl FnMut(&Path) -> bool) -> Vec<Target> {
    WINDOWS_CANDIDATES
        .iter()
        .filter_map(|candidate| {
            let direct = candidate.paths.iter().find_map(|&(root, rel)| {
                let candidate_path = env.root(root)?.join(rel);
                (is_native_windows_exe(&candidate_path) && installed(&candidate_path))
                    .then_some(candidate_path)
            });
            let path = direct.or_else(|| {
                candidate.path_exes.iter().find_map(|exe| {
                    env.path_dirs.iter().find_map(|dir| {
                        if dir.as_os_str().is_empty() {
                            return None;
                        }
                        let candidate_path = dir.join(exe);
                        (is_native_windows_exe(&candidate_path) && installed(&candidate_path))
                            .then_some(candidate_path)
                    })
                })
            })?;
            Some(Target {
                id: candidate.id,
                name: candidate.name,
                path,
                icon: None,
            })
        })
        .collect()
}

#[cfg(any(target_os = "windows", test))]
struct WindowsLaunchSpec {
    program: PathBuf,
    args: Vec<std::ffi::OsString>,
    cwd: PathBuf,
    needs_console: bool,
}

#[cfg(any(target_os = "windows", test))]
fn strip_windows_verbatim(path: &Path) -> PathBuf {
    let Some(text) = path.to_str() else {
        return path.to_path_buf();
    };
    if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{rest}"))
    } else if let Some(rest) = text.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path.to_path_buf()
    }
}

#[cfg(any(target_os = "windows", test))]
fn windows_launch_spec(target: &Target, cwd: &Path) -> WindowsLaunchSpec {
    let clean_cwd = strip_windows_verbatim(cwd);
    let (args, needs_console) = match target.id {
        // `-d .` resolves against `Command::current_dir(&clean_cwd)`, avoiding
        // Windows Terminal's `;` subcommand separator parsing on arbitrary paths.
        "windows-terminal" => (vec!["-d".into(), ".".into()], false),
        // Console shells inherit fresh console handles via `CREATE_NEW_CONSOLE`
        // and start directly in `Command::current_dir(&clean_cwd)`.
        "pwsh" | "powershell" => (vec!["-NoExit".into()], true),
        "alacritty" => (
            vec![
                "--working-directory".into(),
                clean_cwd.as_os_str().to_owned(),
            ],
            false,
        ),
        "wezterm" => (
            vec![
                "start".into(),
                "--cwd".into(),
                clean_cwd.as_os_str().to_owned(),
            ],
            false,
        ),
        _ => (vec![clean_cwd.as_os_str().to_owned()], false),
    };
    WindowsLaunchSpec {
        program: target.path.clone(),
        args,
        cwd: clean_cwd,
        needs_console,
    }
}

/// Native application discovery and launch. Only the real app installs it.
#[derive(Default, Debug)]
pub struct NativeApps;

impl DesktopApps for NativeApps {
    fn detect(&self) -> Vec<Target> {
        #[cfg(target_os = "macos")]
        {
            let home = std::env::var_os("HOME").map(PathBuf::from);
            let mut targets = detect_with(home.as_deref(), Path::is_dir);
            for target in &mut targets {
                target.icon = bundle_icon(&target.path);
            }
            targets
        }
        #[cfg(target_os = "windows")]
        {
            detect_windows_with(&WindowsEnv::from_env(), Path::is_file)
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            Vec::new()
        }
    }

    fn launch(&self, target: &Target, cwd: &Path) -> Result<(), LaunchError> {
        #[cfg(target_os = "macos")]
        {
            if !target.path.is_dir() {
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
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::process::CommandExt as _;
            const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;

            if !is_native_windows_exe(&target.path) || !target.path.is_file() {
                return Err(LaunchError::Unavailable);
            }
            if !cwd.is_absolute() || !cwd.is_dir() {
                return Err(LaunchError::Failed(
                    "The worktree directory is no longer available.".into(),
                ));
            }
            let spec = windows_launch_spec(target, cwd);
            let mut command = std::process::Command::new(&spec.program);
            command.args(&spec.args).current_dir(&spec.cwd);
            if spec.needs_console {
                // Console shells need a real interactive console rather than
                // redirected NUL handles.
                command.creation_flags(CREATE_NEW_CONSOLE);
            } else {
                command
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null());
            }
            // Windows desktop apps remain running after launch; detach once
            // spawned instead of waiting for exit.
            command
                .spawn()
                .map(|_| ())
                .map_err(|error| LaunchError::Failed(error.to_string()))
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            let _ = (target, cwd);
            Err(LaunchError::Unavailable)
        }
    }
}

#[cfg(any(target_os = "macos", test))]
struct LaunchSpec {
    program: &'static str,
    args: Vec<std::ffi::OsString>,
}

#[cfg(any(target_os = "macos", test))]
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

#[cfg(target_os = "macos")]
fn bundle_icon(bundle: &Path) -> Option<Arc<Image>> {
    use gpui::ImageFormat;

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

    #[test]
    fn windows_detection_finds_native_executables_and_ignores_batch_shims() {
        let env = WindowsEnv {
            system_root: Some(PathBuf::from(r"C:\Windows")),
            local_app_data: Some(PathBuf::from(r"C:\Users\me\AppData\Local")),
            program_files: Some(PathBuf::from(r"C:\Program Files")),
            program_files_x86: Some(PathBuf::from(r"C:\Program Files (x86)")),
            path_dirs: vec![PathBuf::from(r"C:\Tools\bin")],
        };
        let explorer = PathBuf::from(r"C:\Windows").join("explorer.exe");
        let vscode = PathBuf::from(r"C:\Users\me\AppData\Local")
            .join(r"Programs\Microsoft VS Code\Code.exe");
        let wt = PathBuf::from(r"C:\Tools\bin").join("wt.exe");
        let pwsh_cmd_only = PathBuf::from(r"C:\Tools\bin").join("pwsh.cmd");
        let installed = [explorer.clone(), vscode.clone(), wt.clone(), pwsh_cmd_only];

        let apps = detect_windows_with(&env, |path| installed.iter().any(|p| p == path));
        assert_eq!(
            apps.iter()
                .map(|app| (app.id, app.name))
                .collect::<Vec<_>>(),
            [
                ("explorer", "File Explorer"),
                ("vscode", "VS Code"),
                ("windows-terminal", "Windows Terminal"),
            ]
        );
        assert_eq!(apps[0].path, explorer);
        assert_eq!(apps[1].path, vscode);
        assert_eq!(apps[2].path, wt);
        assert!(is_native_windows_exe(Path::new(r"C:\Apps\Code.exe")));
        assert!(is_native_windows_exe(Path::new(r"C:\Apps\Code.EXE")));
        assert!(!is_native_windows_exe(Path::new(r"C:\Apps\code.cmd")));
        assert!(!is_native_windows_exe(Path::new(r"C:\Apps\code.bat")));
        assert!(detect_windows_with(&WindowsEnv::default(), |_| false).is_empty());
    }

    #[test]
    fn windows_launch_spec_strips_verbatim_prefix_and_preserves_shell_metachars() {
        let env = WindowsEnv {
            system_root: Some(PathBuf::from(r"C:\Windows")),
            local_app_data: Some(PathBuf::from(r"C:\Users\me\AppData\Local")),
            program_files: Some(PathBuf::from(r"C:\Program Files")),
            program_files_x86: Some(PathBuf::from(r"C:\Program Files (x86)")),
            path_dirs: Vec::new(),
        };
        let verbatim = Path::new(r"\\?\C:\Work\a 'quoted' & (dir); name");
        let clean = Path::new(r"C:\Work\a 'quoted' & (dir); name");
        for target in detect_windows_with(&env, |_| true) {
            let spec = windows_launch_spec(&target, verbatim);
            assert_eq!(spec.program, target.path);
            assert_eq!(spec.cwd, clean);
            match target.id {
                "windows-terminal" => {
                    assert_eq!(spec.args, ["-d", "."]);
                    assert!(!spec.needs_console);
                }
                "pwsh" | "powershell" => {
                    assert_eq!(spec.args, ["-NoExit"]);
                    assert!(spec.needs_console);
                }
                "alacritty" => {
                    assert_eq!(
                        spec.args,
                        [
                            std::ffi::OsString::from("--working-directory"),
                            clean.as_os_str().to_owned()
                        ]
                    );
                    assert!(!spec.needs_console);
                }
                "wezterm" => {
                    assert_eq!(
                        spec.args,
                        [
                            std::ffi::OsString::from("start"),
                            std::ffi::OsString::from("--cwd"),
                            clean.as_os_str().to_owned()
                        ]
                    );
                    assert!(!spec.needs_console);
                }
                _ => {
                    assert_eq!(spec.args, [clean.as_os_str().to_owned()]);
                    assert!(!spec.needs_console);
                }
            }
        }
        assert_eq!(
            strip_windows_verbatim(Path::new(r"\\?\UNC\server\share\repo")),
            PathBuf::from(r"\\server\share\repo")
        );
    }
}
