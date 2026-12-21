//! Machine-local desktop targets. Detection and launch run only on the background
//! executor; tests/headless install a fake and never reach the OS launcher.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use gpui::Image;
#[cfg(target_os = "macos")]
use gpui::ImageFormat;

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
        #[cfg(windows)]
        {
            win::detect()
        }
        #[cfg(not(any(target_os = "macos", windows)))]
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
        #[cfg(windows)]
        {
            win::launch(target, cwd)
        }
        #[cfg(not(any(target_os = "macos", windows)))]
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

#[cfg(windows)]
mod win {
    use std::ffi::{OsStr, OsString, c_void};
    use std::mem::{MaybeUninit, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::process::CommandExt as _;
    use std::path::{Component, Path, PathBuf, Prefix};
    use std::process::{Command, Stdio};

    use fleet_core::win_fs;

    use super::{LaunchError, Target};

    const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;
    const ERROR_CANT_ACCESS_FILE: i32 = 1920;
    const MAX_SHORT_DOS_PATH_UTF16: usize = 260;
    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    const IO_REPARSE_TAG_APPEXECLINK: u32 = 0x8000_001B;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

    #[repr(C)]
    struct Win32FindDataW {
        dw_file_attributes: u32,
        ft_creation_time: [u32; 2],
        ft_last_access_time: [u32; 2],
        ft_last_write_time: [u32; 2],
        n_file_size_high: u32,
        n_file_size_low: u32,
        dw_reserved0: u32,
        dw_reserved1: u32,
        c_file_name: [u16; 260],
        c_alternate_file_name: [u16; 14],
    }

    const _: () = assert!(size_of::<Win32FindDataW>() == 592);

    #[expect(
        unsafe_code,
        reason = "Win32 kernel32 queries authoritative system root and AppExecLink reparse tags"
    )]
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetSystemWindowsDirectoryW(lp_buffer: *mut u16, u_size: u32) -> u32;
        fn FindFirstFileW(
            lp_file_name: *const u16,
            lp_find_file_data: *mut Win32FindDataW,
        ) -> *mut c_void;
        fn FindClose(h_find_file: *mut c_void) -> i32;
    }

    fn system_windows_dir() -> Option<PathBuf> {
        let mut cap = 260usize;
        for _ in 0..4 {
            let mut buf = vec![0u16; cap];
            let Ok(buf_len) = u32::try_from(buf.len()) else {
                return None;
            };
            #[expect(
                unsafe_code,
                reason = "GetSystemWindowsDirectoryW has no safe stdlib wrapper"
            )]
            // SAFETY: `buf` is writable for `buf_len` UTF-16 code units.
            let written = unsafe { GetSystemWindowsDirectoryW(buf.as_mut_ptr(), buf_len) };
            let written_usize = usize::try_from(written).ok()?;
            if written_usize == 0 {
                return None;
            }
            if written_usize < buf.len() {
                let path = PathBuf::from(OsString::from_wide(&buf[..written_usize]));
                return is_local_drive_path(&path).then_some(path);
            }
            cap = written_usize.saturating_add(1);
        }
        None
    }

    fn has_app_exec_link_reparse_tag(path: &Path) -> bool {
        let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.is_empty() || wide.contains(&0) {
            return false;
        }
        wide.push(0);
        let mut data = MaybeUninit::<Win32FindDataW>::zeroed();
        #[expect(
            unsafe_code,
            reason = "FindFirstFileW reads the reparse tag of an App Execution Alias"
        )]
        // SAFETY: `wide` is NUL-terminated UTF-16 and `data` is a writable `WIN32_FIND_DATAW`.
        let handle = unsafe { FindFirstFileW(wide.as_ptr(), data.as_mut_ptr()) };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return false;
        }
        #[expect(
            unsafe_code,
            reason = "FindClose releases the search handle returned by FindFirstFileW"
        )]
        // SAFETY: `handle` is a valid non-null search handle from `FindFirstFileW`.
        unsafe {
            FindClose(handle);
        }
        #[expect(
            unsafe_code,
            reason = "FindFirstFileW succeeded and initialized WIN32_FIND_DATAW"
        )]
        // SAFETY: `FindFirstFileW` succeeded and populated `data`.
        let data = unsafe { data.assume_init() };
        (data.dw_file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0
            && (data.dw_file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
            && data.dw_reserved0 == IO_REPARSE_TAG_APPEXECLINK
    }

    #[derive(Clone, Copy)]
    enum RootKind {
        SystemRoot,
        LocalAppData,
        ProgramFiles,
        ProgramFilesX86,
    }

    #[derive(Clone, Copy)]
    struct JetBrainsRule {
        dir_prefix: &'static str,
        exe_rel: &'static str,
    }

    struct WinCandidate {
        id: &'static str,
        name: &'static str,
        exe_name: &'static str,
        system_only: bool,
        allow_path_lookup: bool,
        locations: &'static [(RootKind, &'static str)],
        jetbrains: Option<JetBrainsRule>,
    }

    const WIN_CANDIDATES: &[WinCandidate] = &[
        WinCandidate {
            id: "explorer",
            name: "File Explorer",
            exe_name: "explorer.exe",
            system_only: true,
            allow_path_lookup: false,
            locations: &[(RootKind::SystemRoot, "explorer.exe")],
            jetbrains: None,
        },
        WinCandidate {
            id: "vscode",
            name: "VS Code",
            exe_name: "Code.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (
                    RootKind::LocalAppData,
                    r"Programs\Microsoft VS Code\Code.exe",
                ),
                (RootKind::ProgramFiles, r"Microsoft VS Code\Code.exe"),
                (RootKind::ProgramFilesX86, r"Microsoft VS Code\Code.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "cursor",
            name: "Cursor",
            exe_name: "Cursor.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::LocalAppData, r"Programs\cursor\Cursor.exe"),
                (RootKind::ProgramFiles, r"cursor\Cursor.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "windsurf",
            name: "Windsurf",
            exe_name: "Windsurf.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::LocalAppData, r"Programs\Windsurf\Windsurf.exe"),
                (RootKind::ProgramFiles, r"Windsurf\Windsurf.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "zed",
            name: "Zed",
            exe_name: "Zed.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::LocalAppData, r"Programs\Zed\Zed.exe"),
                (RootKind::LocalAppData, r"Zed\Zed.exe"),
                (RootKind::ProgramFiles, r"Zed\Zed.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "sublime-text",
            name: "Sublime Text",
            exe_name: "sublime_text.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::ProgramFiles, r"Sublime Text\sublime_text.exe"),
                (RootKind::ProgramFiles, r"Sublime Text 3\sublime_text.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "webstorm",
            name: "WebStorm",
            exe_name: "webstorm64.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[(
                RootKind::LocalAppData,
                r"Programs\WebStorm\bin\webstorm64.exe",
            )],
            jetbrains: Some(JetBrainsRule {
                dir_prefix: "WebStorm",
                exe_rel: r"bin\webstorm64.exe",
            }),
        },
        WinCandidate {
            id: "intellij-idea",
            name: "IntelliJ IDEA",
            exe_name: "idea64.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (
                    RootKind::LocalAppData,
                    r"Programs\IntelliJ IDEA Ultimate\bin\idea64.exe",
                ),
                (
                    RootKind::LocalAppData,
                    r"Programs\IntelliJ IDEA Community Edition\bin\idea64.exe",
                ),
                (
                    RootKind::LocalAppData,
                    r"Programs\IntelliJ IDEA\bin\idea64.exe",
                ),
            ],
            jetbrains: Some(JetBrainsRule {
                dir_prefix: "IntelliJ IDEA",
                exe_rel: r"bin\idea64.exe",
            }),
        },
        WinCandidate {
            id: "windows-terminal",
            name: "Windows Terminal",
            exe_name: "wt.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[(RootKind::LocalAppData, r"Microsoft\WindowsApps\wt.exe")],
            jetbrains: None,
        },
        WinCandidate {
            id: "pwsh",
            name: "PowerShell",
            exe_name: "pwsh.exe",
            system_only: false,
            allow_path_lookup: true,
            locations: &[
                (RootKind::ProgramFiles, r"PowerShell\7\pwsh.exe"),
                (RootKind::LocalAppData, r"Microsoft\WindowsApps\pwsh.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "powershell",
            name: "Windows PowerShell",
            exe_name: "powershell.exe",
            system_only: true,
            allow_path_lookup: false,
            locations: &[(
                RootKind::SystemRoot,
                r"System32\WindowsPowerShell\v1.0\powershell.exe",
            )],
            jetbrains: None,
        },
        WinCandidate {
            id: "git-bash",
            name: "Git Bash",
            exe_name: "git-bash.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::ProgramFiles, r"Git\git-bash.exe"),
                (RootKind::ProgramFilesX86, r"Git\git-bash.exe"),
                (RootKind::LocalAppData, r"Programs\Git\git-bash.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "alacritty",
            name: "Alacritty",
            exe_name: "alacritty.exe",
            system_only: false,
            allow_path_lookup: true,
            locations: &[
                (RootKind::ProgramFiles, r"Alacritty\alacritty.exe"),
                (RootKind::LocalAppData, r"Programs\Alacritty\alacritty.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "warp",
            name: "Warp",
            exe_name: "warp.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[
                (RootKind::LocalAppData, r"Programs\Warp\warp.exe"),
                (RootKind::ProgramFiles, r"Warp\warp.exe"),
            ],
            jetbrains: None,
        },
        WinCandidate {
            id: "fork",
            name: "Fork",
            exe_name: "Fork.exe",
            system_only: false,
            allow_path_lookup: false,
            locations: &[(RootKind::LocalAppData, r"Fork\Fork.exe")],
            jetbrains: None,
        },
    ];

    struct WinRoots {
        system_root: Option<PathBuf>,
        local_app_data: Option<PathBuf>,
        program_files: Option<PathBuf>,
        program_files_x86: Option<PathBuf>,
        path_dirs: Vec<PathBuf>,
    }

    impl WinRoots {
        fn from_env() -> Self {
            let env_local_dir = |name: &str| {
                std::env::var_os(name)
                    .map(PathBuf::from)
                    .filter(|path| is_local_drive_path(path))
            };
            let system_root = system_windows_dir();
            let path_dirs = std::env::var_os("PATH")
                .map(|raw| {
                    std::env::split_paths(&raw)
                        .filter(|dir| is_local_drive_path(dir))
                        .collect()
                })
                .unwrap_or_default();
            Self {
                system_root,
                local_app_data: env_local_dir("LOCALAPPDATA"),
                program_files: env_local_dir("ProgramFiles"),
                program_files_x86: env_local_dir("ProgramFiles(x86)"),
                path_dirs,
            }
        }

        fn dir(&self, kind: RootKind) -> Option<&Path> {
            match kind {
                RootKind::SystemRoot => self.system_root.as_deref(),
                RootKind::LocalAppData => self.local_app_data.as_deref(),
                RootKind::ProgramFiles => self.program_files.as_deref(),
                RootKind::ProgramFilesX86 => self.program_files_x86.as_deref(),
            }
        }

        fn windows_apps_dir(&self) -> Option<PathBuf> {
            self.local_app_data
                .as_deref()
                .map(|base| base.join(r"Microsoft\WindowsApps"))
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct WinLaunchSpec {
        program: PathBuf,
        args: Vec<OsString>,
        current_dir: PathBuf,
        creation_flags: u32,
        inherit_stdio: bool,
    }

    fn has_control_or_nul(path: &Path) -> bool {
        path.as_os_str()
            .encode_wide()
            .any(|unit| unit == 0 || char::from_u32(u32::from(unit)).is_some_and(char::is_control))
    }

    fn has_trailing_separator(path: &Path) -> bool {
        path.as_os_str()
            .encode_wide()
            .last()
            .is_some_and(|unit| unit == u16::from(b'\\') || unit == u16::from(b'/'))
    }

    fn is_local_drive_path(path: &Path) -> bool {
        if path.as_os_str().is_empty() || !path.is_absolute() || has_control_or_nul(path) {
            return false;
        }
        let mut components = path.components();
        let Some(Component::Prefix(prefix)) = components.next() else {
            return false;
        };
        if !matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)) {
            return false;
        }
        !components.any(|component| matches!(component, Component::ParentDir))
    }

    fn is_safe_windows_exe_path(path: &Path) -> bool {
        if !is_local_drive_path(path) || has_trailing_separator(path) {
            return false;
        }
        for component in path.components() {
            if let Component::Normal(segment) = component {
                let Some(text) = segment.to_str() else {
                    return false;
                };
                if text.is_empty() || text.contains(':') {
                    return false;
                }
            }
        }
        let Some(name) = path.file_name().and_then(OsStr::to_str) else {
            return false;
        };
        if name.is_empty() || name.ends_with('.') || name.ends_with(' ') {
            return false;
        }
        Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
    }

    fn is_windows_apps_app_exec_alias(path: &Path, roots: &WinRoots) -> bool {
        let Some(apps_dir) = roots.windows_apps_dir() else {
            return false;
        };
        win_fs::path_starts_with_ci(path, &apps_dir) && has_app_exec_link_reparse_tag(path)
    }

    fn windows_executable_exists(path: &Path, roots: &WinRoots) -> bool {
        if !is_safe_windows_exe_path(path) {
            return false;
        }
        match std::fs::metadata(path) {
            Ok(meta) => meta.is_file(),
            Err(error) if error.raw_os_error() == Some(ERROR_CANT_ACCESS_FILE) => {
                // App Execution Aliases in `%LOCALAPPDATA%\Microsoft\WindowsApps`
                // can report `ERROR_CANT_ACCESS_FILE` on `metadata` while still
                // launching through `CreateProcessW`.
                is_windows_apps_app_exec_alias(path, roots)
            }
            Err(_) => false,
        }
    }

    fn find_jetbrains_exe(
        roots: &WinRoots,
        rule: JetBrainsRule,
        installed: &mut impl FnMut(&Path) -> bool,
    ) -> Option<PathBuf> {
        let mut search_bases = Vec::new();
        if let Some(pf) = roots.program_files.as_deref() {
            search_bases.push(pf.join("JetBrains"));
        }
        if let Some(la) = roots.local_app_data.as_deref() {
            search_bases.push(la.join("Programs"));
        }
        for base in search_bases {
            let Ok(entries) = std::fs::read_dir(&base) else {
                continue;
            };
            let mut dirs: Vec<PathBuf> = entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry.file_name().to_str().is_some_and(|name| {
                        name.get(..rule.dir_prefix.len())
                            .is_some_and(|head| head.eq_ignore_ascii_case(rule.dir_prefix))
                    })
                })
                .map(|entry| entry.path())
                .collect();
            dirs.sort_by(|a, b| b.cmp(a));
            for dir in dirs {
                let candidate = dir.join(rule.exe_rel);
                if is_safe_windows_exe_path(&candidate) && installed(&candidate) {
                    return Some(candidate);
                }
            }
        }
        None
    }

    fn detect_with_roots(
        roots: &WinRoots,
        mut installed: impl FnMut(&Path) -> bool,
    ) -> Vec<Target> {
        let mut found = Vec::new();
        for candidate in WIN_CANDIDATES {
            let mut located = None;
            for &(root_kind, rel) in candidate.locations {
                let Some(base) = roots.dir(root_kind) else {
                    continue;
                };
                let full = base.join(rel);
                if is_safe_windows_exe_path(&full) && installed(&full) {
                    located = Some(full);
                    break;
                }
            }
            if located.is_none()
                && let Some(rule) = candidate.jetbrains
            {
                located = find_jetbrains_exe(roots, rule, &mut installed);
            }
            if located.is_none() && candidate.allow_path_lookup {
                for dir in &roots.path_dirs {
                    let full = dir.join(candidate.exe_name);
                    if is_safe_windows_exe_path(&full) && installed(&full) {
                        located = Some(full);
                        break;
                    }
                }
            }
            if let Some(path) = located {
                found.push(Target {
                    id: candidate.id,
                    name: candidate.name,
                    path,
                    icon: None,
                });
            }
        }
        found
    }

    pub(super) fn detect() -> Vec<Target> {
        let roots = WinRoots::from_env();
        detect_with_roots(&roots, |path| windows_executable_exists(path, &roots))
    }

    fn validate_target_with_roots(
        target: &Target,
        roots: &WinRoots,
    ) -> Result<PathBuf, LaunchError> {
        let Some(candidate) = WIN_CANDIDATES.iter().find(|entry| entry.id == target.id) else {
            return Err(LaunchError::Unavailable);
        };
        if !is_safe_windows_exe_path(&target.path) {
            return Err(LaunchError::Unavailable);
        }
        let Some(file_name) = target.path.file_name().and_then(OsStr::to_str) else {
            return Err(LaunchError::Unavailable);
        };
        if !file_name.eq_ignore_ascii_case(candidate.exe_name) {
            return Err(LaunchError::Unavailable);
        }

        if !candidate.system_only && is_windows_apps_app_exec_alias(&target.path, roots) {
            let Some(apps_dir) = roots.windows_apps_dir() else {
                return Err(LaunchError::Unavailable);
            };
            let expected_alias = apps_dir.join(candidate.exe_name);
            if !win_fs::path_eq_ci(&target.path, &expected_alias) {
                return Err(LaunchError::Unavailable);
            }
            return Ok(strip_short_verbatim_prefix(&target.path));
        }

        let canonical =
            std::fs::canonicalize(&target.path).map_err(|_| LaunchError::Unavailable)?;
        if !canonical.is_file() || !is_safe_windows_exe_path(&canonical) {
            return Err(LaunchError::Unavailable);
        }
        let Some(canon_name) = canonical.file_name().and_then(OsStr::to_str) else {
            return Err(LaunchError::Unavailable);
        };
        if !canon_name.eq_ignore_ascii_case(candidate.exe_name) {
            return Err(LaunchError::Unavailable);
        }
        if candidate.system_only {
            let Some(system_root) = roots.system_root.as_deref() else {
                return Err(LaunchError::Unavailable);
            };
            let matches_pinned = candidate
                .locations
                .iter()
                .filter(|&&(kind, _)| matches!(kind, RootKind::SystemRoot))
                .any(|&(_, rel)| {
                    std::fs::canonicalize(system_root.join(rel))
                        .is_ok_and(|expected| win_fs::path_eq_ci(&canonical, &expected))
                });
            if !matches_pinned {
                return Err(LaunchError::Unavailable);
            }
        }
        Ok(strip_short_verbatim_prefix(&canonical))
    }

    fn strip_short_verbatim_prefix(path: &Path) -> PathBuf {
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        let prefix = [
            u16::from(b'\\'),
            u16::from(b'\\'),
            u16::from(b'?'),
            u16::from(b'\\'),
        ];
        if wide.len() >= 7
            && wide[..4] == prefix
            && u8::try_from(wide[4]).is_ok_and(|b| b.is_ascii_alphabetic())
            && wide[5] == u16::from(b':')
            && wide[6] == u16::from(b'\\')
        {
            let stripped = &wide[4..];
            if stripped.len() < MAX_SHORT_DOS_PATH_UTF16 {
                return PathBuf::from(OsString::from_wide(stripped));
            }
        }
        path.to_path_buf()
    }

    fn prepare_windows_cwd(cwd: &Path) -> Result<PathBuf, LaunchError> {
        let missing =
            || LaunchError::Failed("The worktree directory is no longer available.".into());
        if !is_local_drive_path(cwd) || !cwd.is_dir() {
            return Err(missing());
        }
        let canonical = std::fs::canonicalize(cwd).map_err(|_| missing())?;
        if !is_local_drive_path(&canonical) || !canonical.is_dir() {
            return Err(missing());
        }
        Ok(strip_short_verbatim_prefix(&canonical))
    }

    fn build_launch_spec(target_id: &str, program: &Path, display_cwd: &Path) -> WinLaunchSpec {
        let (args, creation_flags) = match target_id {
            // `-d .` inherits `current_dir` directly so semicolons or spaces in
            // the path are never interpreted as Windows Terminal subcommands.
            "windows-terminal" => (vec![OsString::from("-d"), OsString::from(".")], 0),
            "pwsh" | "powershell" => (vec![OsString::from("-NoExit")], CREATE_NEW_CONSOLE),
            "git-bash" => (vec![OsString::from("--cd=.")], 0),
            "alacritty" => (
                vec![
                    OsString::from("--working-directory"),
                    display_cwd.as_os_str().to_owned(),
                ],
                0,
            ),
            _ => (vec![display_cwd.as_os_str().to_owned()], 0),
        };
        WinLaunchSpec {
            program: program.to_path_buf(),
            args,
            current_dir: display_cwd.to_path_buf(),
            creation_flags,
            // Interactive console shells attach to the new console's CONIN$/CONOUT$
            // only when STARTF_USESTDHANDLES is left unset.
            inherit_stdio: (creation_flags & CREATE_NEW_CONSOLE) != 0,
        }
    }

    pub(super) fn launch(target: &Target, cwd: &Path) -> Result<(), LaunchError> {
        let roots = WinRoots::from_env();
        let program = validate_target_with_roots(target, &roots)?;
        let display_cwd = prepare_windows_cwd(cwd)?;
        let spec = build_launch_spec(target.id, &program, &display_cwd);
        let mut command = Command::new(&spec.program);
        command
            .args(&spec.args)
            .current_dir(&spec.current_dir)
            .creation_flags(spec.creation_flags);
        if !spec.inherit_stdio {
            command
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
        }
        command.spawn().map(|_| ()).map_err(|error| {
            LaunchError::Failed(format!("Could not open {} ({error}).", target.name))
        })
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn touch_file(path: &Path) {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("create parent directories");
            }
            std::fs::write(path, b"stub").expect("write stub file");
        }

        #[test]
        fn windows_discovery_finds_installed_exes_and_skips_batch_wrappers() {
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let sys_root = root.path().join("SysRoot");
            let local_app = root.path().join("LocalApp");
            let prog_files = root.path().join("ProgramFiles");
            let prog_files_x86 = root.path().join("ProgramFilesX86");
            let path_bin = root.path().join("PathBin");

            let explorer = sys_root.join("explorer.exe");
            let powershell = sys_root.join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
            let vscode = local_app.join(r"Programs\Microsoft VS Code\Code.exe");
            let cursor = local_app.join(r"Programs\cursor\Cursor.exe");
            let zed = local_app.join(r"Programs\Zed\Zed.exe");
            let ws_old = prog_files.join(r"JetBrains\WebStorm 2026.1\bin\webstorm64.exe");
            let ws_new = prog_files.join(r"JetBrains\WebStorm 2026.2\bin\webstorm64.exe");
            let wt = local_app.join(r"Microsoft\WindowsApps\wt.exe");
            let pwsh_in_path = path_bin.join("pwsh.exe");
            let git_bash = prog_files.join(r"Git\git-bash.exe");
            // Decoy batch wrapper in PATH must never be picked up.
            let code_cmd = path_bin.join("code.cmd");

            for file in [
                &explorer,
                &powershell,
                &vscode,
                &cursor,
                &zed,
                &ws_old,
                &ws_new,
                &wt,
                &pwsh_in_path,
                &git_bash,
                &code_cmd,
            ] {
                touch_file(file);
            }

            let roots = WinRoots {
                system_root: Some(sys_root),
                local_app_data: Some(local_app),
                program_files: Some(prog_files),
                program_files_x86: Some(prog_files_x86),
                path_dirs: vec![path_bin],
            };

            let apps = detect_with_roots(&roots, |path| windows_executable_exists(path, &roots));
            let ids: Vec<_> = apps.iter().map(|app| app.id).collect();
            assert_eq!(
                ids,
                vec![
                    "explorer",
                    "vscode",
                    "cursor",
                    "zed",
                    "webstorm",
                    "windows-terminal",
                    "pwsh",
                    "powershell",
                    "git-bash",
                ]
            );
            assert_eq!(apps[0].path, explorer);
            assert_eq!(apps[1].path, vscode);
            assert_eq!(apps[4].path, ws_new);
            assert_eq!(apps[6].path, pwsh_in_path);

            let sys_dir = system_windows_dir().expect("authoritative system Windows directory");
            assert!(is_local_drive_path(&sys_dir));
            assert!(sys_dir.is_dir());
        }

        #[test]
        fn windows_exe_and_target_validation_rejects_scripts_unc_ads_and_forged_paths() {
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let sys_root = root.path().join("SysRoot");
            let other_dir = root.path().join("Other");

            let real_explorer = sys_root.join("explorer.exe");
            let temp_explorer = sys_root.join(r"Temp\explorer.exe");
            let fake_explorer = other_dir.join("explorer.exe");
            let temp_powershell = sys_root.join(r"Temp\powershell.exe");
            let real_vscode = other_dir.join("Code.exe");
            let batch_vscode = other_dir.join("code.cmd");
            let ps1_vscode = other_dir.join("code.ps1");
            let cmd_exe = sys_root.join("cmd.exe");

            for file in [
                &real_explorer,
                &temp_explorer,
                &fake_explorer,
                &temp_powershell,
                &real_vscode,
                &batch_vscode,
                &ps1_vscode,
                &cmd_exe,
            ] {
                touch_file(file);
            }

            let mut trailing_bs = real_vscode.as_os_str().to_owned();
            trailing_bs.push("\\");
            let trailing_bs = PathBuf::from(trailing_bs);
            let mut trailing_fs = real_vscode.as_os_str().to_owned();
            trailing_fs.push("/");
            let trailing_fs = PathBuf::from(trailing_fs);

            for bad in [
                batch_vscode.as_path(),
                ps1_vscode.as_path(),
                Path::new("Code.exe"),
                Path::new(r"\\server\share\Code.exe"),
                Path::new(r"\\?\UNC\server\share\Code.exe"),
                &other_dir.join("Code.exe:stream"),
                &other_dir.join("dir:ads").join("Code.exe"),
                &other_dir.join("Code.exe."),
                &other_dir.join("Code.exe "),
                &other_dir.join("sub\0Code.exe"),
                &other_dir.join("..\\Code.exe"),
                trailing_bs.as_path(),
                trailing_fs.as_path(),
            ] {
                assert!(!is_safe_windows_exe_path(bad), "must reject {bad:?}");
            }
            assert!(is_safe_windows_exe_path(&real_vscode));

            let roots = WinRoots {
                system_root: Some(sys_root),
                local_app_data: None,
                program_files: None,
                program_files_x86: None,
                path_dirs: Vec::new(),
            };

            let valid_explorer = Target {
                id: "explorer",
                name: "File Explorer",
                path: real_explorer.clone(),
                icon: None,
            };
            let resolved_explorer =
                validate_target_with_roots(&valid_explorer, &roots).expect("pinned explorer");
            assert!(win_fs::path_eq_ci(&resolved_explorer, &real_explorer));

            let temp_subdir_explorer = Target {
                id: "explorer",
                name: "File Explorer",
                path: temp_explorer,
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&temp_subdir_explorer, &roots),
                Err(LaunchError::Unavailable)
            ));

            let temp_subdir_powershell = Target {
                id: "powershell",
                name: "Windows PowerShell",
                path: temp_powershell,
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&temp_subdir_powershell, &roots),
                Err(LaunchError::Unavailable)
            ));

            let forged_explorer = Target {
                id: "explorer",
                name: "File Explorer",
                path: fake_explorer,
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&forged_explorer, &roots),
                Err(LaunchError::Unavailable)
            ));

            let forged_cmd = Target {
                id: "vscode",
                name: "VS Code",
                path: cmd_exe,
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&forged_cmd, &roots),
                Err(LaunchError::Unavailable)
            ));

            let unknown_id = Target {
                id: "arbitrary",
                name: "Arbitrary",
                path: real_vscode.clone(),
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&unknown_id, &roots),
                Err(LaunchError::Unavailable)
            ));

            let script_target = Target {
                id: "vscode",
                name: "VS Code",
                path: batch_vscode,
                icon: None,
            };
            assert!(matches!(
                validate_target_with_roots(&script_target, &roots),
                Err(LaunchError::Unavailable)
            ));

            let valid_vscode = Target {
                id: "vscode",
                name: "VS Code",
                path: real_vscode.clone(),
                icon: None,
            };
            let resolved_vscode =
                validate_target_with_roots(&valid_vscode, &roots).expect("valid vscode");
            assert!(win_fs::path_eq_ci(&resolved_vscode, &real_vscode));
        }

        #[test]
        fn windows_cwd_validation_rejects_unc_relative_and_control_chars_and_normalizes_verbatim() {
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let worktree = root.path().join("repo & semi; dir");
            std::fs::create_dir_all(&worktree).expect("create worktree dir");
            let marker = worktree.join("file.txt");
            std::fs::write(&marker, b"x").expect("write marker");

            let display = prepare_windows_cwd(&worktree).expect("valid local worktree");
            assert!(display.is_dir());
            assert!(
                !display.to_string_lossy().starts_with(r"\\?\"),
                "short canonical path should drop verbatim prefix: {display:?}"
            );

            for bad in [
                Path::new("relative/worktree"),
                Path::new(r"\\server\share\worktree"),
                Path::new(r"\\?\UNC\server\share\worktree"),
                marker.as_path(),
                &root.path().join("missing-dir"),
                &root.path().join("bad\ndir"),
                &root.path().join("bad\0dir"),
            ] {
                assert!(prepare_windows_cwd(bad).is_err(), "must reject {bad:?}");
            }

            let long_segment = "a".repeat(260);
            let long_verbatim = PathBuf::from(format!(r"\\?\X:\{long_segment}"));
            assert_eq!(strip_short_verbatim_prefix(&long_verbatim), long_verbatim);
        }

        #[test]
        fn windows_launch_spec_uses_direct_exe_argv_without_shell_interpolation() {
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let hostile_cwd = root.path().join("wt & %TEMP% ^ ; 'quoted' (sub) !bang!");
            std::fs::create_dir_all(&hostile_cwd).expect("create hostile cwd");
            let display_cwd = prepare_windows_cwd(&hostile_cwd).expect("prepare hostile cwd");

            for candidate in WIN_CANDIDATES {
                let exe = root.path().join(candidate.exe_name);
                let spec = build_launch_spec(candidate.id, &exe, &display_cwd);
                assert_eq!(spec.program, exe);
                assert_eq!(spec.current_dir, display_cwd);
                assert!(
                    !spec.current_dir.to_string_lossy().starts_with(r"\\?\"),
                    "short current_dir must not use verbatim prefix: {:?}",
                    spec.current_dir
                );
                assert!(
                    !spec
                        .program
                        .file_name()
                        .and_then(OsStr::to_str)
                        .is_some_and(|n| n.eq_ignore_ascii_case("cmd.exe")),
                    "must never invoke cmd.exe"
                );
                match candidate.id {
                    "windows-terminal" => {
                        assert_eq!(spec.args, vec![OsString::from("-d"), OsString::from(".")]);
                        assert_eq!(spec.creation_flags, 0);
                        assert!(!spec.inherit_stdio);
                    }
                    "pwsh" | "powershell" => {
                        assert_eq!(spec.args, vec![OsString::from("-NoExit")]);
                        assert_eq!(spec.creation_flags, CREATE_NEW_CONSOLE);
                        assert!(spec.inherit_stdio);
                    }
                    "git-bash" => {
                        assert_eq!(spec.args, vec![OsString::from("--cd=.")]);
                        assert_eq!(spec.creation_flags, 0);
                        assert!(!spec.inherit_stdio);
                    }
                    "alacritty" => {
                        assert_eq!(
                            spec.args,
                            vec![
                                OsString::from("--working-directory"),
                                display_cwd.as_os_str().to_owned()
                            ]
                        );
                        assert_eq!(spec.creation_flags, 0);
                        assert!(!spec.inherit_stdio);
                    }
                    _ => {
                        assert_eq!(spec.args, vec![display_cwd.as_os_str().to_owned()]);
                        assert_eq!(spec.creation_flags, 0);
                        assert!(!spec.inherit_stdio);
                    }
                }
            }
        }
    }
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
