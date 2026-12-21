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
    use std::fs::{File, OpenOptions};
    use std::mem::{MaybeUninit, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};
    use std::os::windows::io::{FromRawHandle as _, OwnedHandle};
    use std::os::windows::process::CommandExt as _;
    use std::path::{Component, Path, PathBuf, Prefix};
    use std::process::{Command, Stdio};
    use std::ptr;

    use fleet_core::win_fs;

    use super::{LaunchError, Target};

    const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;
    const MAX_SHORT_DOS_PATH_UTF16: usize = 260;
    // Win32 `CreateProcessW` appends `\` and NUL inside `MAX_PATH` (260), so
    // non-root DOS working directories fit up to 258 UTF-16 code units.
    const MAX_WIN32_CWD_UTF16: usize = MAX_SHORT_DOS_PATH_UTF16 - 2;
    const MAX_REPARSE_DEPTH: usize = 8;
    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const REPARSE_TAG_NAME_SURROGATE: u32 = 0x2000_0000;
    const IO_REPARSE_TAG_DFS: u32 = 0x8000_000A;
    const IO_REPARSE_TAG_DFSR: u32 = 0x8000_0012;
    const IO_REPARSE_TAG_NFS: u32 = 0x8000_0014;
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

    #[repr(C)]
    struct StartupInfoW {
        cb: u32,
        lp_reserved: *mut u16,
        lp_desktop: *mut u16,
        lp_title: *mut u16,
        dw_x: u32,
        dw_y: u32,
        dw_x_size: u32,
        dw_y_size: u32,
        dw_x_count_chars: u32,
        dw_y_count_chars: u32,
        dw_fill_attribute: u32,
        dw_flags: u32,
        w_show_window: u16,
        cb_reserved2: u16,
        lp_reserved2: *mut u8,
        h_std_input: *mut c_void,
        h_std_output: *mut c_void,
        h_std_error: *mut c_void,
    }

    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<StartupInfoW>() == 104);

    #[repr(C)]
    struct ProcessInformation {
        h_process: *mut c_void,
        h_thread: *mut c_void,
        dw_process_id: u32,
        dw_thread_id: u32,
    }

    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<ProcessInformation>() == 24);

    #[expect(
        unsafe_code,
        reason = "Win32 kernel32 queries system root, short paths, reparse tags, and spawns detached consoles"
    )]
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetSystemWindowsDirectoryW(lp_buffer: *mut u16, u_size: u32) -> u32;
        fn GetShortPathNameW(
            lpsz_long_path: *const u16,
            lpsz_short_path: *mut u16,
            cch_buffer: u32,
        ) -> u32;
        fn GetLongPathNameW(
            lpsz_short_path: *const u16,
            lpsz_long_path: *mut u16,
            cch_buffer: u32,
        ) -> u32;
        fn FindFirstFileW(
            lp_file_name: *const u16,
            lp_find_file_data: *mut Win32FindDataW,
        ) -> *mut c_void;
        fn FindClose(h_find_file: *mut c_void) -> i32;
        fn CreateProcessW(
            lp_application_name: *const u16,
            lp_command_line: *mut u16,
            lp_process_attributes: *const c_void,
            lp_thread_attributes: *const c_void,
            b_inherit_handles: i32,
            dw_creation_flags: u32,
            lp_environment: *const c_void,
            lp_current_directory: *const u16,
            lp_startup_info: *const StartupInfoW,
            lp_process_information: *mut ProcessInformation,
        ) -> i32;
    }

    fn encode_wide_nul(value: &OsStr) -> Option<Vec<u16>> {
        let mut wide: Vec<u16> = value.encode_wide().collect();
        if wide.is_empty() || wide.contains(&0) {
            return None;
        }
        wide.push(0);
        Some(wide)
    }

    fn system_windows_dir() -> Option<PathBuf> {
        let mut cap = MAX_SHORT_DOS_PATH_UTF16;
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

    fn query_win32_path_name(
        path: &Path,
        query: unsafe extern "system" fn(*const u16, *mut u16, u32) -> u32,
    ) -> Option<PathBuf> {
        let wide = encode_wide_nul(path.as_os_str())?;
        let mut cap = MAX_SHORT_DOS_PATH_UTF16;
        for _ in 0..4 {
            let mut buf = vec![0u16; cap];
            let Ok(buf_len) = u32::try_from(buf.len()) else {
                return None;
            };
            #[expect(
                unsafe_code,
                reason = "Win32 path-name query has no safe stdlib wrapper"
            )]
            // SAFETY: `wide` is NUL-terminated UTF-16 and `buf` is writable for `buf_len` units.
            let written = unsafe { query(wide.as_ptr(), buf.as_mut_ptr(), buf_len) };
            let written_usize = usize::try_from(written).ok()?;
            if written_usize == 0 {
                return None;
            }
            if written_usize < buf.len() {
                return Some(PathBuf::from(OsString::from_wide(&buf[..written_usize])));
            }
            cap = written_usize.saturating_add(1);
        }
        None
    }

    fn short_path_name(path: &Path) -> Option<PathBuf> {
        query_win32_path_name(path, GetShortPathNameW)
    }

    fn long_path_name(path: &Path) -> Option<PathBuf> {
        query_win32_path_name(path, GetLongPathNameW)
    }

    fn find_reparse_tag(path: &Path) -> Option<(u32, u32)> {
        let wide = encode_wide_nul(path.as_os_str())?;
        let mut data = MaybeUninit::<Win32FindDataW>::zeroed();
        #[expect(
            unsafe_code,
            reason = "FindFirstFileW reads the reparse tag of a directory entry without following it"
        )]
        // SAFETY: `wide` is NUL-terminated UTF-16 and `data` is a writable `WIN32_FIND_DATAW`.
        let handle = unsafe { FindFirstFileW(wide.as_ptr(), data.as_mut_ptr()) };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return None;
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
        ((data.dw_file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0)
            .then_some((data.dw_file_attributes, data.dw_reserved0))
    }

    fn has_app_exec_link_reparse_tag(path: &Path) -> bool {
        find_reparse_tag(path).is_some_and(|(attrs, tag)| {
            (attrs & FILE_ATTRIBUTE_DIRECTORY) == 0 && tag == IO_REPARSE_TAG_APPEXECLINK
        })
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
            let path_dirs = std::env::var_os("PATH")
                .map(|raw| std::env::split_paths(&raw).collect())
                .unwrap_or_default();
            Self::from_parts(
                system_windows_dir(),
                std::env::var_os("LOCALAPPDATA").map(PathBuf::from),
                std::env::var_os("ProgramFiles").map(PathBuf::from),
                std::env::var_os("ProgramFiles(x86)").map(PathBuf::from),
                path_dirs,
                is_local_drive_letter,
            )
        }

        fn from_parts(
            system_root: Option<PathBuf>,
            local_app_data: Option<PathBuf>,
            program_files: Option<PathBuf>,
            program_files_x86: Option<PathBuf>,
            path_dirs: Vec<PathBuf>,
            mut is_local_drive: impl FnMut(u8) -> bool,
        ) -> Self {
            Self {
                system_root: system_root
                    .filter(|dir| is_local_drive_path_with(dir, &mut is_local_drive)),
                local_app_data: local_app_data
                    .filter(|dir| is_local_drive_path_with(dir, &mut is_local_drive)),
                program_files: program_files
                    .filter(|dir| is_local_drive_path_with(dir, &mut is_local_drive)),
                program_files_x86: program_files_x86
                    .filter(|dir| is_local_drive_path_with(dir, &mut is_local_drive)),
                path_dirs: path_dirs
                    .into_iter()
                    .filter(|dir| is_local_drive_path_with(dir, &mut is_local_drive))
                    .collect(),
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

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum WinStdioMode {
        Null,
        NewConsoleFresh,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct WinLaunchSpec {
        program: PathBuf,
        args: Vec<OsString>,
        current_dir: PathBuf,
        creation_flags: u32,
        stdio: WinStdioMode,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct PreparedWinCwd {
        display: PathBuf,
        process_cwd: Option<PathBuf>,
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

    fn is_verbatim_wide(wide: &[u16]) -> bool {
        wide.len() >= 4
            && wide[..4]
                == [
                    u16::from(b'\\'),
                    u16::from(b'\\'),
                    u16::from(b'?'),
                    u16::from(b'\\'),
                ]
    }

    fn local_drive_letter(path: &Path) -> Option<u8> {
        if path.as_os_str().is_empty() || !path.is_absolute() || has_control_or_nul(path) {
            return None;
        }
        let mut components = path.components();
        let Some(Component::Prefix(prefix)) = components.next() else {
            return None;
        };
        let (Prefix::Disk(drive) | Prefix::VerbatimDisk(drive)) = prefix.kind() else {
            return None;
        };
        if components.any(|component| matches!(component, Component::ParentDir)) {
            return None;
        }
        Some(drive)
    }

    fn is_local_drive_letter(drive: u8) -> bool {
        win_fs::ensure_local_drive_letter(drive).is_ok()
    }

    fn is_local_drive_path_with(path: &Path, is_local_drive: &mut impl FnMut(u8) -> bool) -> bool {
        local_drive_letter(path).is_some_and(is_local_drive)
    }

    fn is_local_drive_path(path: &Path) -> bool {
        is_local_drive_path_with(path, &mut is_local_drive_letter)
    }

    fn build_local_drive_path(drive: u8, segments: &[OsString], prefer_verbatim: bool) -> PathBuf {
        let mut wide = Vec::new();
        let mut total = 3usize;
        for seg in segments {
            total = total.saturating_add(seg.encode_wide().count() + 1);
        }
        let needs_verbatim = prefer_verbatim
            || total > MAX_WIN32_CWD_UTF16
            || segments.iter().any(|seg| {
                let ends_dot_or_space = seg
                    .encode_wide()
                    .last()
                    .is_some_and(|u| u == u16::from(b'.') || u == u16::from(b' '));
                let lossy = seg.to_string_lossy();
                ends_dot_or_space || lossy.contains(':') || win_fs::is_reserved_device_name(&lossy)
            });
        if needs_verbatim {
            wide.extend_from_slice(&[
                u16::from(b'\\'),
                u16::from(b'\\'),
                u16::from(b'?'),
                u16::from(b'\\'),
            ]);
        }
        wide.extend_from_slice(&[u16::from(drive), u16::from(b':'), u16::from(b'\\')]);
        for (idx, seg) in segments.iter().enumerate() {
            if idx > 0 {
                wide.push(u16::from(b'\\'));
            }
            wide.extend(seg.encode_wide());
        }
        PathBuf::from(OsString::from_wide(&wide))
    }

    fn resolve_reparse_target(
        prefix: &Path,
        target: &Path,
        remaining: &[OsString],
    ) -> Option<PathBuf> {
        if target.as_os_str().is_empty() || has_control_or_nul(target) {
            return None;
        }
        let mut target_components = target.components();
        let first = target_components.next()?;
        let (drive, mut segments, prefer_verbatim) = match first {
            Component::Prefix(prefix_comp) => {
                let (drive, verbatim) = match prefix_comp.kind() {
                    Prefix::Disk(d) => (d, false),
                    Prefix::VerbatimDisk(d) => (d, true),
                    _ => return None,
                };
                if !matches!(target_components.next(), Some(Component::RootDir)) {
                    return None;
                }
                (drive, Vec::new(), verbatim)
            }
            Component::RootDir => {
                let mut rest = target_components.clone();
                if let Some(Component::Normal(head)) = rest.next()
                    && head
                        .to_str()
                        .is_some_and(|s| s == "??" || s.eq_ignore_ascii_case("device"))
                {
                    return None;
                }
                let drive = local_drive_letter(prefix)?;
                let verbatim =
                    is_verbatim_wide(&prefix.as_os_str().encode_wide().collect::<Vec<_>>());
                (drive, Vec::new(), verbatim)
            }
            Component::CurDir | Component::ParentDir | Component::Normal(_) => {
                let parent = prefix.parent()?;
                let drive = local_drive_letter(parent)?;
                let verbatim =
                    is_verbatim_wide(&parent.as_os_str().encode_wide().collect::<Vec<_>>());
                let mut stack = Vec::new();
                for comp in parent.components() {
                    if let Component::Normal(seg) = comp {
                        stack.push(seg.to_os_string());
                    }
                }
                match first {
                    Component::CurDir => {}
                    Component::ParentDir => {
                        stack.pop()?;
                    }
                    Component::Normal(seg) => stack.push(seg.to_os_string()),
                    _ => return None,
                }
                (drive, stack, verbatim)
            }
        };

        for comp in target_components {
            match comp {
                Component::CurDir => {}
                Component::ParentDir => {
                    segments.pop()?;
                }
                Component::Normal(seg) => segments.push(seg.to_os_string()),
                Component::Prefix(_) | Component::RootDir => return None,
            }
        }
        segments.extend(remaining.iter().cloned());
        Some(build_local_drive_path(drive, &segments, prefer_verbatim))
    }

    fn is_unreadable_redirect_reparse_tag(tag: u32) -> bool {
        (tag & REPARSE_TAG_NAME_SURROGATE) != 0
            || matches!(
                tag,
                IO_REPARSE_TAG_DFS
                    | IO_REPARSE_TAG_DFSR
                    | IO_REPARSE_TAG_NFS
                    | IO_REPARSE_TAG_APPEXECLINK
            )
    }

    fn is_local_reparse_chain_with(
        path: &Path,
        depth: usize,
        get_attrs: &mut impl FnMut(&Path) -> Option<u32>,
        read_link: &mut impl FnMut(&Path) -> Option<PathBuf>,
        get_reparse_tag: &mut impl FnMut(&Path) -> Option<u32>,
        is_local_drive: &mut impl FnMut(u8) -> bool,
    ) -> bool {
        if !is_local_drive_path_with(path, is_local_drive) {
            return false;
        }
        let mut prefix = PathBuf::new();
        let mut normals: Vec<OsString> = Vec::new();
        for comp in path.components() {
            match comp {
                Component::Prefix(_) | Component::RootDir => prefix.push(comp),
                Component::Normal(seg) => normals.push(seg.to_os_string()),
                Component::CurDir | Component::ParentDir => return false,
            }
        }
        for idx in 0..normals.len() {
            prefix.push(&normals[idx]);
            let Some(attrs) = get_attrs(&prefix) else {
                return false;
            };
            if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                if let Some(target) = read_link(&prefix) {
                    if depth == 0 {
                        return false;
                    }
                    let Some(resolved) =
                        resolve_reparse_target(&prefix, &target, &normals[idx + 1..])
                    else {
                        return false;
                    };
                    return is_local_reparse_chain_with(
                        &resolved,
                        depth - 1,
                        get_attrs,
                        read_link,
                        get_reparse_tag,
                        is_local_drive,
                    );
                }
                let Some(tag) = get_reparse_tag(&prefix) else {
                    return false;
                };
                if is_unreadable_redirect_reparse_tag(tag) {
                    return false;
                }
            }
        }
        true
    }

    fn is_local_reparse_chain(path: &Path) -> bool {
        is_local_reparse_chain_with(
            path,
            MAX_REPARSE_DEPTH,
            &mut |p| {
                std::fs::symlink_metadata(p)
                    .ok()
                    .map(|m| m.file_attributes())
            },
            &mut |p| std::fs::read_link(p).ok(),
            &mut |p| find_reparse_tag(p).map(|(_, tag)| tag),
            &mut is_local_drive_letter,
        )
    }

    fn open_metadata_handle(path: &Path) -> Option<File> {
        OpenOptions::new()
            .access_mode(win_fs::FILE_READ_ATTRIBUTES)
            .share_mode(win_fs::SHARE_ALL)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .ok()
    }

    fn local_object_identity(path: &Path, expect_dir: bool) -> Option<win_fs::StableFileId> {
        let handle = open_metadata_handle(path)?;
        win_fs::ensure_handle_on_local_disk(&handle).ok()?;
        let identity = win_fs::file_identity(&handle).ok()?;
        if identity.is_dir() != expect_dir {
            return None;
        }
        identity.stable_id().ok()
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
        win_fs::path_starts_with_ci(path, &apps_dir)
            && path.parent().is_some_and(is_local_reparse_chain)
            && has_app_exec_link_reparse_tag(path)
    }

    fn find_jetbrains_exe(
        roots: &WinRoots,
        candidate: &WinCandidate,
        rule: JetBrainsRule,
        valid: &mut impl FnMut(&WinCandidate, &Path) -> bool,
    ) -> Option<PathBuf> {
        let mut search_bases = Vec::new();
        if let Some(pf) = roots.program_files.as_deref() {
            search_bases.push(pf.join("JetBrains"));
        }
        if let Some(la) = roots.local_app_data.as_deref() {
            search_bases.push(la.join("Programs"));
        }
        for base in search_bases {
            if !is_local_reparse_chain(&base) {
                continue;
            }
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
                let path = dir.join(rule.exe_rel);
                if is_safe_windows_exe_path(&path) && valid(candidate, &path) {
                    return Some(path);
                }
            }
        }
        None
    }

    fn detect_with_roots(
        roots: &WinRoots,
        mut valid: impl FnMut(&WinCandidate, &Path) -> bool,
    ) -> Vec<Target> {
        let mut found = Vec::new();
        for candidate in WIN_CANDIDATES {
            let mut located = None;
            for &(root_kind, rel) in candidate.locations {
                let Some(base) = roots.dir(root_kind) else {
                    continue;
                };
                let full = base.join(rel);
                if is_safe_windows_exe_path(&full) && valid(candidate, &full) {
                    located = Some(full);
                    break;
                }
            }
            if located.is_none()
                && let Some(rule) = candidate.jetbrains
            {
                located = find_jetbrains_exe(roots, candidate, rule, &mut valid);
            }
            if located.is_none() && candidate.allow_path_lookup {
                for dir in &roots.path_dirs {
                    let full = dir.join(candidate.exe_name);
                    if is_safe_windows_exe_path(&full) && valid(candidate, &full) {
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

    fn detect_validated_with_roots(roots: &WinRoots) -> Vec<Target> {
        detect_with_roots(roots, |candidate, path| {
            validate_candidate_with_roots(candidate, path, roots).is_ok()
        })
    }

    pub(super) fn detect() -> Vec<Target> {
        let roots = WinRoots::from_env();
        detect_validated_with_roots(&roots)
    }

    fn validate_candidate_with_roots(
        candidate: &WinCandidate,
        path: &Path,
        roots: &WinRoots,
    ) -> Result<PathBuf, LaunchError> {
        if !is_safe_windows_exe_path(path) {
            return Err(LaunchError::Unavailable);
        }
        let Some(file_name) = path.file_name().and_then(OsStr::to_str) else {
            return Err(LaunchError::Unavailable);
        };
        if !file_name.eq_ignore_ascii_case(candidate.exe_name) {
            return Err(LaunchError::Unavailable);
        }

        if !candidate.system_only && is_windows_apps_app_exec_alias(path, roots) {
            let Some(apps_dir) = roots.windows_apps_dir() else {
                return Err(LaunchError::Unavailable);
            };
            let expected_alias = apps_dir.join(candidate.exe_name);
            if !win_fs::path_eq_ci(path, &expected_alias) {
                return Err(LaunchError::Unavailable);
            }
            return Ok(strip_short_verbatim_prefix(path));
        }

        if !is_local_reparse_chain(path) {
            return Err(LaunchError::Unavailable);
        }
        let canonical = std::fs::canonicalize(path).map_err(|_| LaunchError::Unavailable)?;
        if !is_safe_windows_exe_path(&canonical) {
            return Err(LaunchError::Unavailable);
        }
        let Some(canon_id) = local_object_identity(&canonical, false) else {
            return Err(LaunchError::Unavailable);
        };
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
                    let expected_path = system_root.join(rel);
                    is_local_reparse_chain(&expected_path)
                        && std::fs::canonicalize(&expected_path)
                            .is_ok_and(|expected| win_fs::path_eq_ci(&canonical, &expected))
                });
            if !matches_pinned {
                return Err(LaunchError::Unavailable);
            }
        }
        Ok(shorten_verified_verbatim(&canonical, canon_id, false))
    }

    fn validate_target_with_roots(
        target: &Target,
        roots: &WinRoots,
    ) -> Result<PathBuf, LaunchError> {
        let Some(candidate) = WIN_CANDIDATES.iter().find(|entry| entry.id == target.id) else {
            return Err(LaunchError::Unavailable);
        };
        validate_candidate_with_roots(candidate, &target.path, roots)
    }

    fn has_unsafe_dos_component(path: &Path) -> bool {
        path.components().any(|component| match component {
            Component::Normal(segment) => {
                let ends_dot_or_space = segment
                    .encode_wide()
                    .last()
                    .is_some_and(|unit| unit == u16::from(b'.') || unit == u16::from(b' '));
                if ends_dot_or_space {
                    return true;
                }
                let lossy = segment.to_string_lossy();
                lossy.contains(':') || win_fs::is_reserved_device_name(&lossy)
            }
            Component::ParentDir | Component::CurDir => true,
            Component::Prefix(_) | Component::RootDir => false,
        })
    }

    fn fits_win32_current_dir(path: &Path) -> bool {
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        !wide.is_empty()
            && wide.len() <= MAX_WIN32_CWD_UTF16
            && !is_verbatim_wide(&wide)
            && !has_unsafe_dos_component(path)
    }

    fn verbatim_for_long_local_path(path: &Path) -> Option<PathBuf> {
        let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
        if raw.len() <= MAX_WIN32_CWD_UTF16
            || is_verbatim_wide(&raw)
            || has_unsafe_dos_component(path)
        {
            return None;
        }
        let mut components = path.components();
        let Some(Component::Prefix(prefix)) = components.next() else {
            return None;
        };
        if !matches!(prefix.kind(), Prefix::Disk(_)) {
            return None;
        }
        if components.any(|comp| matches!(comp, Component::CurDir | Component::ParentDir)) {
            return None;
        }
        let mut wide = Vec::with_capacity(raw.len() + 4);
        wide.extend_from_slice(&[
            u16::from(b'\\'),
            u16::from(b'\\'),
            u16::from(b'?'),
            u16::from(b'\\'),
        ]);
        let mut prev_sep = false;
        for unit in raw {
            let normalized = if unit == u16::from(b'/') {
                u16::from(b'\\')
            } else {
                unit
            };
            let is_sep = normalized == u16::from(b'\\');
            if is_sep && prev_sep {
                continue;
            }
            wide.push(normalized);
            prev_sep = is_sep;
        }
        Some(PathBuf::from(OsString::from_wide(&wide)))
    }

    fn strip_short_verbatim_prefix(path: &Path) -> PathBuf {
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.len() >= 7
            && is_verbatim_wide(&wide)
            && u8::try_from(wide[4]).is_ok_and(|b| b.is_ascii_alphabetic())
            && wide[5] == u16::from(b':')
            && wide[6] == u16::from(b'\\')
        {
            let stripped = &wide[4..];
            if stripped.len() < MAX_SHORT_DOS_PATH_UTF16 {
                let candidate = PathBuf::from(OsString::from_wide(stripped));
                if !has_unsafe_dos_component(&candidate) {
                    return candidate;
                }
            }
        }
        path.to_path_buf()
    }

    fn shorten_verified_verbatim_with(
        canonical: &Path,
        expected_id: win_fs::StableFileId,
        mut lookup_id: impl FnMut(&Path) -> Option<win_fs::StableFileId>,
    ) -> PathBuf {
        let shortened = strip_short_verbatim_prefix(canonical);
        if shortened == canonical {
            return canonical.to_path_buf();
        }
        if lookup_id(&shortened) == Some(expected_id) {
            shortened
        } else {
            canonical.to_path_buf()
        }
    }

    fn shorten_verified_verbatim(
        canonical: &Path,
        expected_id: win_fs::StableFileId,
        expect_dir: bool,
    ) -> PathBuf {
        shorten_verified_verbatim_with(canonical, expected_id, |path| {
            local_object_identity(path, expect_dir)
        })
    }

    fn resolve_verified_short_dir_with(
        canonical: &Path,
        expected_id: win_fs::StableFileId,
        mut get_short: impl FnMut(&Path) -> Option<PathBuf>,
        mut lookup_id: impl FnMut(&Path) -> Option<win_fs::StableFileId>,
        mut is_local_drive: impl FnMut(u8) -> bool,
    ) -> Option<PathBuf> {
        let short_raw = get_short(canonical)?;
        let candidate = strip_short_verbatim_prefix(&short_raw);
        if !fits_win32_current_dir(&candidate)
            || !is_local_drive_path_with(&candidate, &mut is_local_drive)
        {
            return None;
        }
        (lookup_id(&candidate) == Some(expected_id)).then_some(candidate)
    }

    fn resolve_verified_short_dir(
        canonical: &Path,
        expected_id: win_fs::StableFileId,
    ) -> Option<PathBuf> {
        resolve_verified_short_dir_with(
            canonical,
            expected_id,
            short_path_name,
            |path| local_object_identity(path, true),
            is_local_drive_letter,
        )
    }

    fn open_local_dir_no_follow(probe: &Path) -> Option<File> {
        match win_fs::open_dir_walk_no_follow(probe) {
            Ok(handle) => return Some(handle),
            Err(err) if err.kind() == std::io::ErrorKind::InvalidInput => {
                if is_local_reparse_chain(probe)
                    && let Some(long_path) = long_path_name(probe)
                    && long_path != probe
                    && is_local_drive_path(&long_path)
                    && let Ok(handle) = win_fs::open_dir_walk_no_follow(&long_path)
                {
                    return Some(handle);
                }
            }
            Err(_) => return None,
        }
        let wide: Vec<u16> = probe.as_os_str().encode_wide().collect();
        if !is_verbatim_wide(&wide) || !has_unsafe_dos_component(probe) {
            return None;
        }
        let parent = probe.parent()?;
        let _parent_pin = win_fs::open_dir_walk_pinned_no_follow(parent).ok()?;
        OpenOptions::new()
            .access_mode(win_fs::FILE_READ_ATTRIBUTES)
            .share_mode(win_fs::SHARE_ALL)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(probe)
            .ok()
    }

    fn inspect_local_dir_handle(handle: &File) -> Option<(PathBuf, win_fs::StableFileId)> {
        win_fs::ensure_handle_on_local_disk(handle).ok()?;
        let identity = win_fs::file_identity(handle).ok()?;
        if !identity.is_dir() || identity.is_reparse_point() {
            return None;
        }
        let stable_id = identity.stable_id().ok()?;
        let final_path = win_fs::handle_final_path(handle).ok()?;
        is_local_drive_path(&final_path).then_some((final_path, stable_id))
    }

    fn prepare_windows_cwd_with_hook(
        cwd: &Path,
        after_open: impl FnOnce(),
    ) -> Result<PreparedWinCwd, LaunchError> {
        let missing =
            || LaunchError::Failed("The worktree directory is no longer available.".into());
        if !is_local_drive_path(cwd) {
            return Err(missing());
        }
        let probe = verbatim_for_long_local_path(cwd).unwrap_or_else(|| cwd.to_path_buf());
        let dir_handle = open_local_dir_no_follow(&probe).ok_or_else(missing)?;
        after_open();
        let (canonical, canon_id) = inspect_local_dir_handle(&dir_handle).ok_or_else(missing)?;
        let normalized_probe: PathBuf = probe.components().collect();
        if !win_fs::path_eq_ci(&canonical, &normalized_probe)
            && open_local_dir_no_follow(&probe)
                .and_then(|reopen| inspect_local_dir_handle(&reopen))
                .is_none_or(|(_, reopen_id)| reopen_id != canon_id)
        {
            return Err(missing());
        }
        let display = shorten_verified_verbatim(&canonical, canon_id, true);
        let process_cwd = if fits_win32_current_dir(&display) {
            Some(display.clone())
        } else {
            resolve_verified_short_dir(&canonical, canon_id)
        };
        if win_fs::handle_final_path(&dir_handle).ok().as_deref() != Some(canonical.as_path()) {
            return Err(missing());
        }
        Ok(PreparedWinCwd {
            display,
            process_cwd,
        })
    }

    fn prepare_windows_cwd(cwd: &Path) -> Result<PreparedWinCwd, LaunchError> {
        prepare_windows_cwd_with_hook(cwd, || {})
    }

    fn fallback_short_dir(program: &Path, roots: &WinRoots, worktree: &Path) -> Option<PathBuf> {
        if let Some(parent) = program.parent()
            && fits_win32_current_dir(parent)
            && is_local_drive_path(parent)
            && parent.is_dir()
        {
            return Some(parent.to_path_buf());
        }
        if let Some(sys_root) = roots.system_root.as_deref()
            && fits_win32_current_dir(sys_root)
            && is_local_drive_path(sys_root)
            && sys_root.is_dir()
        {
            return Some(sys_root.to_path_buf());
        }
        local_drive_letter(worktree).map(|drive| {
            let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\')];
            PathBuf::from(OsString::from_wide(&root))
        })
    }

    fn build_launch_spec(
        target_id: &str,
        target_name: &str,
        program: &Path,
        cwd: &PreparedWinCwd,
        fallback_cwd: Option<&Path>,
    ) -> Result<WinLaunchSpec, LaunchError> {
        let too_long = || {
            LaunchError::Failed(format!(
                "Could not open {target_name}: the worktree path exceeds the Windows working-directory limit."
            ))
        };
        let (args, creation_flags, requires_worktree_cwd) = match target_id {
            // `-d .` inherits `current_dir` directly so semicolons or spaces in
            // the path are never interpreted as Windows Terminal subcommands.
            "windows-terminal" => (vec![OsString::from("-d"), OsString::from(".")], 0, true),
            "pwsh" | "powershell" => (vec![OsString::from("-NoExit")], CREATE_NEW_CONSOLE, true),
            "git-bash" => (vec![OsString::from("--cd=.")], 0, true),
            "alacritty" => (
                vec![
                    OsString::from("--working-directory"),
                    cwd.display.as_os_str().to_owned(),
                ],
                0,
                false,
            ),
            _ => (vec![cwd.display.as_os_str().to_owned()], 0, false),
        };
        let current_dir = if requires_worktree_cwd {
            cwd.process_cwd
                .as_deref()
                .filter(|dir| fits_win32_current_dir(dir))
                .ok_or_else(too_long)?
                .to_path_buf()
        } else {
            cwd.process_cwd
                .as_deref()
                .filter(|dir| fits_win32_current_dir(dir))
                .or_else(|| fallback_cwd.filter(|dir| fits_win32_current_dir(dir)))
                .ok_or_else(too_long)?
                .to_path_buf()
        };
        let stdio = if (creation_flags & CREATE_NEW_CONSOLE) != 0 {
            WinStdioMode::NewConsoleFresh
        } else {
            WinStdioMode::Null
        };
        Ok(WinLaunchSpec {
            program: program.to_path_buf(),
            args,
            current_dir,
            creation_flags,
            stdio,
        })
    }

    fn make_win32_command_line(program: &Path, args: &[OsString]) -> Option<Vec<u16>> {
        let program_wide: Vec<u16> = program.as_os_str().encode_wide().collect();
        if program_wide.is_empty()
            || program_wide.contains(&0)
            || program_wide.contains(&u16::from(b'"'))
        {
            return None;
        }
        let mut cmd = Vec::with_capacity(program_wide.len() + 3);
        cmd.push(u16::from(b'"'));
        cmd.extend_from_slice(&program_wide);
        cmd.push(u16::from(b'"'));
        for arg in args {
            let arg_wide: Vec<u16> = arg.encode_wide().collect();
            if arg_wide.contains(&0) {
                return None;
            }
            cmd.push(u16::from(b' '));
            let needs_quotes = arg_wide.is_empty()
                || arg_wide.iter().any(|&unit| {
                    unit == u16::from(b' ') || unit == u16::from(b'\t') || unit == u16::from(b'"')
                });
            if !needs_quotes {
                cmd.extend_from_slice(&arg_wide);
                continue;
            }
            cmd.push(u16::from(b'"'));
            let mut backslashes = 0usize;
            for &unit in &arg_wide {
                if unit == u16::from(b'\\') {
                    backslashes += 1;
                    cmd.push(unit);
                } else if unit == u16::from(b'"') {
                    for _ in 0..=backslashes {
                        cmd.push(u16::from(b'\\'));
                    }
                    cmd.push(unit);
                    backslashes = 0;
                } else {
                    backslashes = 0;
                    cmd.push(unit);
                }
            }
            for _ in 0..backslashes {
                cmd.push(u16::from(b'\\'));
            }
            cmd.push(u16::from(b'"'));
        }
        cmd.push(0);
        Some(cmd)
    }

    fn spawn_new_console_process(
        program: &Path,
        args: &[OsString],
        current_dir: &Path,
        creation_flags: u32,
        startup_flags: u32,
        show_cmd: u16,
    ) -> std::io::Result<OwnedHandle> {
        let invalid = || {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid Windows launch argument",
            )
        };
        let app_w = encode_wide_nul(program.as_os_str()).ok_or_else(invalid)?;
        let mut cmd_w = make_win32_command_line(program, args).ok_or_else(invalid)?;
        let cwd_w = encode_wide_nul(current_dir.as_os_str()).ok_or_else(invalid)?;
        let cb = u32::try_from(size_of::<StartupInfoW>()).map_err(|_| invalid())?;
        // Leave `STARTF_USESTDHANDLES` unset and pass `bInheritHandles = FALSE`
        // so Windows allocates fresh console standard handles for the new console
        // instead of inheriting redirected parent handles.
        let si = StartupInfoW {
            cb,
            lp_reserved: ptr::null_mut(),
            lp_desktop: ptr::null_mut(),
            lp_title: ptr::null_mut(),
            dw_x: 0,
            dw_y: 0,
            dw_x_size: 0,
            dw_y_size: 0,
            dw_x_count_chars: 0,
            dw_y_count_chars: 0,
            dw_fill_attribute: 0,
            dw_flags: startup_flags,
            w_show_window: show_cmd,
            cb_reserved2: 0,
            lp_reserved2: ptr::null_mut(),
            h_std_input: ptr::null_mut(),
            h_std_output: ptr::null_mut(),
            h_std_error: ptr::null_mut(),
        };
        let mut pi = ProcessInformation {
            h_process: ptr::null_mut(),
            h_thread: ptr::null_mut(),
            dw_process_id: 0,
            dw_thread_id: 0,
        };
        #[expect(
            unsafe_code,
            reason = "CreateProcessW spawns a new-console shell with bInheritHandles=FALSE and fresh console stdio"
        )]
        // SAFETY: `app_w`, `cmd_w`, and `cwd_w` are NUL-terminated UTF-16 buffers,
        // `cmd_w` is mutable as required by `CreateProcessW`, and `si`/`pi` are valid.
        let ok = unsafe {
            CreateProcessW(
                app_w.as_ptr(),
                cmd_w.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                0,
                creation_flags,
                ptr::null(),
                cwd_w.as_ptr(),
                &raw const si,
                &raw mut pi,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        if !pi.h_thread.is_null() && pi.h_thread != INVALID_HANDLE_VALUE {
            #[expect(
                unsafe_code,
                reason = "CreateProcessW returned an owned thread handle to close via OwnedHandle"
            )]
            // SAFETY: `pi.h_thread` is a valid owned handle returned by `CreateProcessW`.
            let _thread = unsafe { OwnedHandle::from_raw_handle(pi.h_thread) };
        }
        if pi.h_process.is_null() || pi.h_process == INVALID_HANDLE_VALUE {
            return Err(std::io::Error::other(
                "CreateProcessW returned an invalid process handle",
            ));
        }
        #[expect(
            unsafe_code,
            reason = "CreateProcessW returned an owned process handle wrapped in OwnedHandle"
        )]
        // SAFETY: `pi.h_process` is a valid owned handle returned by `CreateProcessW`.
        Ok(unsafe { OwnedHandle::from_raw_handle(pi.h_process) })
    }

    pub(super) fn launch(target: &Target, cwd: &Path) -> Result<(), LaunchError> {
        let roots = WinRoots::from_env();
        let program = validate_target_with_roots(target, &roots)?;
        let prepared_cwd = prepare_windows_cwd(cwd)?;
        let fallback_cwd = fallback_short_dir(&program, &roots, &prepared_cwd.display);
        let spec = build_launch_spec(
            target.id,
            target.name,
            &program,
            &prepared_cwd,
            fallback_cwd.as_deref(),
        )?;
        match spec.stdio {
            WinStdioMode::Null => Command::new(&spec.program)
                .args(&spec.args)
                .current_dir(&spec.current_dir)
                .creation_flags(spec.creation_flags)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map(|_| ()),
            WinStdioMode::NewConsoleFresh => spawn_new_console_process(
                &spec.program,
                &spec.args,
                &spec.current_dir,
                spec.creation_flags,
                0,
                0,
            )
            .map(|_| ()),
        }
        .map_err(|error| LaunchError::Failed(format!("Could not open {} ({error}).", target.name)))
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

            let apps = detect_validated_with_roots(&roots);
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

            for (id, name, path) in [
                ("explorer", "File Explorer", temp_explorer),
                ("powershell", "Windows PowerShell", temp_powershell),
                ("explorer", "File Explorer", fake_explorer),
                ("vscode", "VS Code", cmd_exe),
                ("arbitrary", "Arbitrary", real_vscode.clone()),
                ("vscode", "VS Code", batch_vscode),
            ] {
                let target = Target {
                    id,
                    name,
                    path,
                    icon: None,
                };
                assert!(matches!(
                    validate_target_with_roots(&target, &roots),
                    Err(LaunchError::Unavailable)
                ));
            }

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

            let prepared = prepare_windows_cwd(&worktree).expect("valid local worktree");
            assert!(prepared.display.is_dir());
            assert!(
                !prepared.display.to_string_lossy().starts_with(r"\\?\"),
                "short canonical path should drop verbatim prefix: {:?}",
                prepared.display
            );
            assert_eq!(prepared.process_cwd.as_ref(), Some(&prepared.display));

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
            let prepared_cwd = prepare_windows_cwd(&hostile_cwd).expect("prepare hostile cwd");

            for candidate in WIN_CANDIDATES {
                let exe = root.path().join(candidate.exe_name);
                let spec = build_launch_spec(
                    candidate.id,
                    candidate.name,
                    &exe,
                    &prepared_cwd,
                    Some(root.path()),
                )
                .expect("launch spec for short cwd");
                assert_eq!(spec.program, exe);
                assert_eq!(spec.current_dir, prepared_cwd.display);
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
                        assert_eq!(spec.stdio, WinStdioMode::Null);
                    }
                    "pwsh" | "powershell" => {
                        assert_eq!(spec.args, vec![OsString::from("-NoExit")]);
                        assert_eq!(spec.creation_flags, CREATE_NEW_CONSOLE);
                        assert_eq!(spec.stdio, WinStdioMode::NewConsoleFresh);
                    }
                    "git-bash" => {
                        assert_eq!(spec.args, vec![OsString::from("--cd=.")]);
                        assert_eq!(spec.creation_flags, 0);
                        assert_eq!(spec.stdio, WinStdioMode::Null);
                    }
                    "alacritty" => {
                        assert_eq!(
                            spec.args,
                            vec![
                                OsString::from("--working-directory"),
                                prepared_cwd.display.as_os_str().to_owned()
                            ]
                        );
                        assert_eq!(spec.creation_flags, 0);
                        assert_eq!(spec.stdio, WinStdioMode::Null);
                    }
                    _ => {
                        assert_eq!(spec.args, vec![prepared_cwd.display.as_os_str().to_owned()]);
                        assert_eq!(spec.creation_flags, 0);
                        assert_eq!(spec.stdio, WinStdioMode::Null);
                    }
                }
            }
        }

        #[test]
        fn win_roots_rejects_remote_drives_before_metadata_probes() {
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let local_bin = root.path().join("LocalBin");
            let local_pwsh = local_bin.join("pwsh.exe");
            touch_file(&local_pwsh);

            let roots = WinRoots::from_parts(
                Some(PathBuf::from(r"Z:\RemoteSys")),
                Some(PathBuf::from(r"Z:\RemoteLocalApp")),
                Some(PathBuf::from(r"Z:\RemoteProgramFiles")),
                Some(PathBuf::from(r"Z:\RemoteProgramFilesX86")),
                vec![PathBuf::from(r"Z:\RemoteBin"), local_bin.clone()],
                |drive| !drive.eq_ignore_ascii_case(&b'Z') && is_local_drive_letter(drive),
            );
            assert!(
                roots.system_root.is_none()
                    && roots.local_app_data.is_none()
                    && roots.program_files.is_none()
                    && roots.program_files_x86.is_none()
            );
            assert_eq!(roots.path_dirs, vec![local_bin.clone()]);

            let mut probed = Vec::new();
            let apps = detect_with_roots(&roots, |candidate, path| {
                probed.push(path.to_path_buf());
                validate_candidate_with_roots(candidate, path, &roots).is_ok()
            });
            assert!(!probed.iter().any(|p| local_drive_letter(p) == Some(b'Z')));
            assert_eq!(apps.len(), 1);
            assert_eq!((apps[0].id, &apps[0].path), ("pwsh", &local_pwsh));

            let all_remote = WinRoots::from_parts(None, None, None, None, vec![local_bin], |_| {
                win_fs::is_local_drive_type(win_fs::DRIVE_REMOTE)
            });
            assert_eq!(all_remote.path_dirs, Vec::<PathBuf>::new());
            let mut remote_probes = 0usize;
            let remote_apps = detect_with_roots(&all_remote, |_, _| {
                remote_probes += 1;
                true
            });
            assert!(remote_apps.is_empty() && remote_probes == 0);

            let mut drive_check = |drive: u8| {
                win_fs::is_local_drive_type(if drive.eq_ignore_ascii_case(&b'Z') {
                    win_fs::DRIVE_REMOTE
                } else {
                    win_fs::DRIVE_FIXED
                })
            };
            for (path, expected) in [
                (r"Z:\Share\bin", false),
                (r"\\?\Z:\Share\bin", false),
                (r"C:\Local\bin", true),
                (r"\\?\C:\Local\bin", true),
            ] {
                assert_eq!(
                    is_local_drive_path_with(Path::new(path), &mut drive_check),
                    expected
                );
            }
        }

        #[test]
        fn win_discovery_skips_invalid_candidate_and_selects_later_valid_match() {
            const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;

            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let local_app = root.path().join("LocalApp");
            let prog_files = root.path().join("ProgramFiles");
            let path_first = root.path().join("PathFirst");
            let path_second = root.path().join("PathSecond");
            let decoy_dir = root.path().join("Decoy");

            let decoy_exe = decoy_dir.join("other.exe");
            let valid_pwsh = path_second.join("pwsh.exe");
            let valid_vscode = prog_files.join(r"Microsoft VS Code\Code.exe");
            touch_file(&decoy_exe);
            touch_file(&valid_pwsh);
            touch_file(&valid_vscode);

            let first_pwsh_link = path_first.join("pwsh.exe");
            std::fs::create_dir_all(&path_first).expect("create first PATH dir");
            let first_vscode_link = local_app.join(r"Programs\Microsoft VS Code\Code.exe");
            if let Some(parent) = first_vscode_link.parent() {
                std::fs::create_dir_all(parent).expect("create first vscode dir");
            }

            match std::os::windows::fs::symlink_file(&decoy_exe, &first_pwsh_link) {
                Ok(()) => {
                    std::os::windows::fs::symlink_file(&decoy_exe, &first_vscode_link)
                        .expect("create second decoy symlink");
                    let roots = WinRoots {
                        system_root: None,
                        local_app_data: Some(local_app),
                        program_files: Some(prog_files),
                        program_files_x86: None,
                        path_dirs: vec![path_first, path_second.clone()],
                    };
                    let apps = detect_validated_with_roots(&roots);
                    let pwsh = apps
                        .iter()
                        .find(|app| app.id == "pwsh")
                        .expect("later valid pwsh selected");
                    assert_eq!(pwsh.path, valid_pwsh);
                    let vscode = apps
                        .iter()
                        .find(|app| app.id == "vscode")
                        .expect("later valid vscode selected");
                    assert_eq!(vscode.path, valid_vscode);

                    let rejected_target = Target {
                        id: "pwsh",
                        name: "PowerShell",
                        path: first_pwsh_link,
                        icon: None,
                    };
                    assert!(matches!(
                        validate_target_with_roots(&rejected_target, &roots),
                        Err(LaunchError::Unavailable)
                    ));
                }
                Err(error) if error.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD) => {}
                Err(error) => panic!("unexpected symlink_file error: {error}"),
            }

            let dir_collision = root.path().join("DirCollision");
            std::fs::create_dir_all(dir_collision.join("pwsh.exe"))
                .expect("create directory matching exe name");
            let collision_roots = WinRoots {
                system_root: None,
                local_app_data: None,
                program_files: None,
                program_files_x86: None,
                path_dirs: vec![dir_collision, path_second],
            };
            let collision_apps = detect_validated_with_roots(&collision_roots);
            assert_eq!(collision_apps.len(), 1);
            assert_eq!(collision_apps[0].id, "pwsh");
            assert_eq!(collision_apps[0].path, valid_pwsh);

            let seam_first = root.path().join("SeamFirst");
            let seam_second = root.path().join("SeamSecond");
            let seam_first_pwsh = seam_first.join("pwsh.exe");
            let seam_second_pwsh = seam_second.join("pwsh.exe");
            touch_file(&seam_first_pwsh);
            touch_file(&seam_second_pwsh);
            let seam_roots = WinRoots {
                system_root: None,
                local_app_data: None,
                program_files: None,
                program_files_x86: None,
                path_dirs: vec![seam_first, seam_second],
            };
            let mut visited = Vec::new();
            let seam_apps = detect_with_roots(&seam_roots, |candidate, path| {
                if candidate.id == "pwsh" {
                    visited.push(path.to_path_buf());
                    path == seam_second_pwsh
                } else {
                    false
                }
            });
            assert_eq!(visited, vec![seam_first_pwsh, seam_second_pwsh.clone()]);
            assert_eq!(seam_apps.len(), 1);
            assert_eq!(seam_apps[0].path, seam_second_pwsh);
        }

        #[test]
        fn win_verbatim_cwd_keeps_prefix_for_trailing_dot_space_and_id_mismatch() {
            struct VerbatimDirGuard(PathBuf);
            impl Drop for VerbatimDirGuard {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir(&self.0);
                }
            }

            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let plain_dir = root.path().join("wt");
            std::fs::create_dir_all(&plain_dir).expect("create sibling dir");
            let canon_root = std::fs::canonicalize(root.path()).expect("canonical tempdir");
            let plain_id = local_object_identity(&plain_dir, true).expect("sibling file id");

            for suffix in ["wt.", "wt "] {
                let special = canon_root.join(suffix);
                std::fs::create_dir(&special).expect("create verbatim special dir");
                let _guard = VerbatimDirGuard(special.clone());

                let special_id =
                    local_object_identity(&special, true).expect("verbatim special file id");
                assert_ne!(
                    special_id, plain_id,
                    "verbatim directory {suffix:?} must be distinct from sibling"
                );

                let prepared = prepare_windows_cwd(&special).expect("prepare verbatim special cwd");
                assert!(
                    prepared.display.to_string_lossy().starts_with(r"\\?\"),
                    "verbatim prefix must stay for {suffix:?}: {:?}",
                    prepared.display
                );
                assert_eq!(
                    local_object_identity(&prepared.display, true),
                    Some(special_id),
                    "prepared cwd for {suffix:?} must open the exact same object"
                );
                if let Some(ref short_dir) = prepared.process_cwd {
                    assert!(fits_win32_current_dir(short_dir));
                    assert_eq!(local_object_identity(short_dir, true), Some(special_id));
                }
            }

            for keep in [
                Path::new(r"\\?\C:\tmp\dir."),
                Path::new(r"\\?\C:\tmp\dir "),
                Path::new(r"\\?\C:\tmp\parent.\child"),
                Path::new(r"\\?\C:\tmp\parent \child"),
                Path::new(r"\\?\C:\tmp\CON"),
                Path::new(r"\\?\C:\tmp\NUL.txt"),
            ] {
                assert_eq!(
                    strip_short_verbatim_prefix(keep),
                    keep,
                    "must keep verbatim prefix for {keep:?}"
                );
            }

            let canon_plain = std::fs::canonicalize(&plain_dir).expect("canonical sibling");
            let wrong_id = (plain_id.0, plain_id.1 ^ 1);
            assert_eq!(
                shorten_verified_verbatim_with(&canon_plain, plain_id, |_| Some(wrong_id)),
                canon_plain
            );
            assert_eq!(
                shorten_verified_verbatim_with(&canon_plain, plain_id, |_| None),
                canon_plain
            );
            let matched =
                shorten_verified_verbatim_with(&canon_plain, plain_id, |_| Some(plain_id));
            assert!(!matched.to_string_lossy().starts_with(r"\\?\"));
        }

        #[test]
        fn win_new_console_spawn_detaches_redirected_parent_stdio() {
            use std::os::windows::io::AsRawHandle as _;

            const PROBE_DIR_ENV: &str = "FLEET_OPEN_IN_STDIO_PROBE_DIR";
            const STD_INPUT_HANDLE: u32 = (-10i32).cast_unsigned();
            const STD_OUTPUT_HANDLE: u32 = (-11i32).cast_unsigned();
            const STD_ERROR_HANDLE: u32 = (-12i32).cast_unsigned();
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            const STARTF_USESHOWWINDOW: u32 = 0x0000_0001;
            const SW_HIDE: u16 = 0;

            #[expect(
                unsafe_code,
                reason = "Win32 kernel32 test helpers inspect child console handles and wait for exit"
            )]
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn GetStdHandle(n_std_handle: u32) -> *mut c_void;
                fn GetFileType(h_file: *mut c_void) -> u32;
                fn GetConsoleMode(h_console_handle: *mut c_void, lp_mode: *mut u32) -> i32;
                fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
                fn GetExitCodeProcess(h_process: *mut c_void, lp_exit_code: *mut u32) -> i32;
            }

            let describe_stdio = || -> String {
                let inspect = |std_id: u32| -> (u32, bool) {
                    #[expect(
                        unsafe_code,
                        reason = "Query standard handle type and console mode inside test helper"
                    )]
                    // SAFETY: `GetStdHandle`, `GetFileType`, and `GetConsoleMode` accept any std handle ID/handle.
                    unsafe {
                        let handle = GetStdHandle(std_id);
                        let file_type = GetFileType(handle);
                        let mut mode = 0u32;
                        let is_console = GetConsoleMode(handle, &raw mut mode) != 0;
                        (file_type, is_console)
                    }
                };
                let (in_ft, in_con) = inspect(STD_INPUT_HANDLE);
                let (out_ft, out_con) = inspect(STD_OUTPUT_HANDLE);
                let (err_ft, err_con) = inspect(STD_ERROR_HANDLE);
                format!("in={in_ft},{in_con}\nout={out_ft},{out_con}\nerr={err_ft},{err_con}\n")
            };

            if let Some(probe_dir) = std::env::var_os(PROBE_DIR_ENV) {
                let probe_dir = PathBuf::from(probe_dir);
                let sentinel = probe_dir.join("spawned.flag");
                if sentinel.exists() {
                    std::fs::write(probe_dir.join("grandchild.txt"), describe_stdio())
                        .expect("write grandchild stdio report");
                    return;
                }
                std::fs::write(probe_dir.join("parent.txt"), describe_stdio())
                    .expect("write parent stdio report");
                std::fs::write(&sentinel, b"1").expect("write stage sentinel");

                let exe = std::env::current_exe().expect("current_exe");
                let child_args = vec![
                    OsString::from("--exact"),
                    OsString::from(
                        "open_in::win::tests::win_new_console_spawn_detaches_redirected_parent_stdio",
                    ),
                ];
                let proc_handle = spawn_new_console_process(
                    &exe,
                    &child_args,
                    &probe_dir,
                    CREATE_NEW_CONSOLE,
                    STARTF_USESHOWWINDOW,
                    SW_HIDE,
                )
                .expect("spawn hidden new-console grandchild");
                let mut exit_code = 1u32;
                #[expect(
                    unsafe_code,
                    reason = "Wait for hidden test child process before returning"
                )]
                // SAFETY: `proc_handle` is a valid owned process handle.
                let wait_rc = unsafe {
                    let rc = WaitForSingleObject(proc_handle.as_raw_handle(), 10_000);
                    let _ = GetExitCodeProcess(proc_handle.as_raw_handle(), &raw mut exit_code);
                    rc
                };
                assert_eq!(wait_rc, 0, "grandchild timed out");
                assert_eq!(exit_code, 0, "grandchild exited with {exit_code}");
                return;
            }

            let encoded = make_win32_command_line(
                Path::new(r"C:\Program Files\PowerShell\7\pwsh.exe"),
                &[
                    OsString::from("-NoExit"),
                    OsString::from(r#"a "b" c\"#),
                    OsString::from(""),
                ],
            )
            .expect("encode command line");
            let decoded = OsString::from_wide(&encoded[..encoded.len() - 1]);
            assert_eq!(
                decoded,
                OsString::from(
                    r#""C:\Program Files\PowerShell\7\pwsh.exe" -NoExit "a \"b\" c\\" """#
                )
            );
            assert!(
                make_win32_command_line(Path::new(r#"C:\bad"exe.exe"#), &[]).is_none(),
                "must reject embedded quote in executable path"
            );
            assert!(
                make_win32_command_line(Path::new(r"C:\ok.exe"), &[OsString::from("a\0b")])
                    .is_none(),
                "must reject embedded NUL in argument"
            );

            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let exe = std::env::current_exe().expect("current_exe");
            let child = Command::new(&exe)
                .args([
                    "--exact",
                    "open_in::win::tests::win_new_console_spawn_detaches_redirected_parent_stdio",
                ])
                .current_dir(root.path())
                .env(PROBE_DIR_ENV, root.path())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .expect("spawn redirected intermediate parent");
            let output = child.wait_with_output().expect("wait for parent");
            assert!(
                output.status.success(),
                "parent helper failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );

            let parent_report = std::fs::read_to_string(root.path().join("parent.txt"))
                .expect("read parent report");
            assert_eq!(
                parent_report, "in=3,false\nout=3,false\nerr=3,false\n",
                "intermediate parent must have redirected pipe handles"
            );

            let grandchild_report = std::fs::read_to_string(root.path().join("grandchild.txt"))
                .expect("read grandchild report");
            assert_eq!(
                grandchild_report, "in=2,true\nout=2,true\nerr=2,true\n",
                "new-console child must receive fresh console handles, not parent pipes or NUL"
            );
        }

        #[test]
        fn win_long_worktree_cwd_uses_verified_short_path_or_argv_fallback_and_refuses_cwd_only_targets()
         {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;

            struct LongTreeGuard(PathBuf);
            impl Drop for LongTreeGuard {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }

            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let canon_root = std::fs::canonicalize(root.path()).expect("canonical tempdir");
            let long_anchor = canon_root.join("long_wt_root");
            let mut long_dir = long_anchor.clone();
            let segment = "sub_directory_segment_0123456789_abcdef";
            while long_dir.as_os_str().encode_wide().count() < 280 {
                long_dir = long_dir.join(segment);
            }
            std::fs::create_dir_all(&long_dir).expect("create >260-char worktree");
            let _cleanup = LongTreeGuard(long_anchor);

            let long_id = local_object_identity(&long_dir, true).expect("long dir identity");
            let prepared_verbatim =
                prepare_windows_cwd(&long_dir).expect("prepare verbatim long worktree");
            assert!(
                prepared_verbatim
                    .display
                    .to_string_lossy()
                    .starts_with(r"\\?\")
            );
            assert_eq!(
                local_object_identity(&prepared_verbatim.display, true),
                Some(long_id)
            );
            if let Some(ref short_dir) = prepared_verbatim.process_cwd {
                assert!(fits_win32_current_dir(short_dir));
                assert_eq!(local_object_identity(short_dir, true), Some(long_id));
            }

            let non_verbatim_long =
                PathBuf::from(win_fs::strip_verbatim(&long_dir.to_string_lossy()));
            assert!(!non_verbatim_long.to_string_lossy().starts_with(r"\\?\"));
            let prepared_plain = prepare_windows_cwd(&non_verbatim_long)
                .expect("prepare non-verbatim long worktree");
            assert_eq!(prepared_plain.display, prepared_verbatim.display);
            assert_eq!(prepared_plain.process_cwd, prepared_verbatim.process_cwd);

            // Deterministic seam checks for `resolve_verified_short_dir_with`.
            let short_dir = root.path().join("SHORT~1");
            std::fs::create_dir_all(&short_dir).expect("create short alias stand-in");
            let short_verbatim = std::fs::canonicalize(&short_dir).expect("canonical short");
            let short_plain = strip_short_verbatim_prefix(&short_verbatim);
            let wrong_id = (long_id.0, long_id.1 ^ 1);
            let verified_short = resolve_verified_short_dir_with(
                &long_dir,
                long_id,
                |_| Some(short_verbatim.clone()),
                |p| (p == short_plain).then_some(long_id),
                |_| true,
            );
            assert_eq!(verified_short, Some(short_plain.clone()));

            for (candidate, id, label) in [
                (short_verbatim.clone(), wrong_id, "mismatched FileId"),
                (long_dir.clone(), long_id, "overlong short spelling"),
                (PathBuf::from(r"Z:\SHORT~1"), long_id, "remote drive short"),
            ] {
                assert_eq!(
                    resolve_verified_short_dir_with(
                        &long_dir,
                        long_id,
                        |_| Some(candidate.clone()),
                        |_| Some(id),
                        |drive| !drive.eq_ignore_ascii_case(&b'Z'),
                    ),
                    None,
                    "must reject {label}"
                );
            }

            // Case (a): identity-verified short path works for all 15 targets.
            let with_short = PreparedWinCwd {
                display: prepared_verbatim.display.clone(),
                process_cwd: Some(short_plain.clone()),
            };
            let fallback_dir = root.path().join("AppBin");
            std::fs::create_dir_all(&fallback_dir).expect("create fallback app dir");
            for candidate in WIN_CANDIDATES {
                let exe = fallback_dir.join(candidate.exe_name);
                let spec = build_launch_spec(
                    candidate.id,
                    candidate.name,
                    &exe,
                    &with_short,
                    Some(&fallback_dir),
                )
                .expect("short path enables every target");
                assert_eq!(spec.current_dir, short_plain);
            }

            // Case (b) & (c): no short path fits -> argv targets use safe short fallback,
            // cwd-only targets refuse cleanly with a user-facing error.
            let without_short = PreparedWinCwd {
                display: prepared_verbatim.display.clone(),
                process_cwd: None,
            };
            let roots = WinRoots {
                system_root: system_windows_dir(),
                local_app_data: None,
                program_files: None,
                program_files_x86: None,
                path_dirs: Vec::new(),
            };
            for candidate in WIN_CANDIDATES {
                let exe = fallback_dir.join(candidate.exe_name);
                let chosen_fallback = fallback_short_dir(&exe, &roots, &without_short.display);
                assert_eq!(chosen_fallback.as_deref(), Some(fallback_dir.as_path()));
                let result = build_launch_spec(
                    candidate.id,
                    candidate.name,
                    &exe,
                    &without_short,
                    chosen_fallback.as_deref(),
                );
                match candidate.id {
                    "windows-terminal" | "pwsh" | "powershell" | "git-bash" => {
                        assert!(
                            matches!(result, Err(LaunchError::Failed(ref msg)) if msg.contains(candidate.name)),
                            "cwd-only target {} must refuse cleanly: {result:?}",
                            candidate.id
                        );
                    }
                    "alacritty" => {
                        let spec = result.expect("alacritty accepts full path in argv");
                        assert_eq!(spec.current_dir, fallback_dir);
                        assert!(fits_win32_current_dir(&spec.current_dir));
                        assert_eq!(
                            spec.args,
                            vec![
                                OsString::from("--working-directory"),
                                without_short.display.as_os_str().to_owned()
                            ]
                        );
                    }
                    _ => {
                        let spec = result.expect("argv target accepts full path in argv");
                        assert_eq!(spec.current_dir, fallback_dir);
                        assert!(fits_win32_current_dir(&spec.current_dir));
                        assert_eq!(
                            spec.args,
                            vec![without_short.display.as_os_str().to_owned()]
                        );
                    }
                }
            }

            let exe = std::env::current_exe().expect("current_exe");
            let spawn_in = |dir: &Path| {
                Command::new(&exe)
                    .arg("--list")
                    .current_dir(dir)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .status()
            };
            // Real 252- and 258-unit DOS paths succeed directly; 259 exceeds the Win32 cutoff.
            let plain_root = win_fs::strip_verbatim(&canon_root.to_string_lossy());
            let _bounds_cleanup = LongTreeGuard(canon_root.join("cwd_bounds"));
            let make_exact_dir = |tag: &str, target_len: usize| -> PathBuf {
                let mut rel = format!(r"\cwd_bounds\{tag}");
                let mut rem = target_len - (plain_root.encode_utf16().count() + rel.len());
                let mut idx = 0usize;
                while rem > 41 {
                    let seg = format!(r"\s{idx:02}_{}", "x".repeat(36));
                    rel.push_str(&seg);
                    rem -= seg.len();
                    idx += 1;
                }
                rel.push('\\');
                rel.push_str(&"a".repeat(rem - 1));
                let plain = PathBuf::from(format!("{plain_root}{rel}"));
                let verbatim = PathBuf::from(format!(r"\\?\{plain_root}{rel}"));
                assert_eq!(plain.as_os_str().encode_wide().count(), target_len);
                std::fs::create_dir_all(&verbatim).expect("create exact-length dir");
                plain
            };
            for exact_len in [252usize, 258usize] {
                let plain = make_exact_dir(&format!("len_{exact_len}"), exact_len);
                let prepared = prepare_windows_cwd(&plain).expect("prepare 248..=258 cwd");
                assert_eq!(prepared.display, plain);
                assert_eq!(prepared.process_cwd.as_ref(), Some(&plain));
                let spec = build_launch_spec("pwsh", "PowerShell", &exe, &prepared, None)
                    .expect("cwd-only target accepts 248..=258 DOS cwd");
                assert_eq!(spec.current_dir, plain);
                assert!(
                    spawn_in(&spec.current_dir)
                        .expect("spawn in DOS cwd")
                        .success()
                );
            }
            let plain_259 = make_exact_dir("len_259", 259);
            assert!(!fits_win32_current_dir(&plain_259));
            assert!(spawn_in(&plain_259).is_err(), "259-unit DOS cwd must fail");
            assert!(
                spawn_in(&fallback_dir)
                    .expect("spawn in fallback dir")
                    .success()
            );
            assert!(
                spawn_in(&without_short.display).is_err(),
                "spawning directly with >260-char verbatim current_dir must fail"
            );
        }

        #[test]
        fn win_reparse_chain_rejects_unc_and_remote_targets_before_canonicalize() {
            use std::os::windows::io::AsRawHandle as _;

            const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;
            const FILE_ATTR_NORMAL: u32 = 0x0080;
            const IO_REPARSE_TAG_CLOUD: u32 = 0x9000_001A;

            let mut local_only = |drive: u8| !drive.eq_ignore_ascii_case(&b'Z');
            let mut single_reparse =
                |path: &str, reparse_at: &str, attrs: u32, link: Option<&str>, tag: Option<u32>| {
                    is_local_reparse_chain_with(
                        Path::new(path),
                        MAX_REPARSE_DEPTH,
                        &mut |p| {
                            Some(if p == Path::new(reparse_at) {
                                attrs
                            } else {
                                FILE_ATTRIBUTE_DIRECTORY
                            })
                        },
                        &mut |_| link.map(PathBuf::from),
                        &mut |_| tag,
                        &mut local_only,
                    )
                };

            for remote_target in [
                r"\\server\share\pwsh.exe",
                r"\??\UNC\server\share\pwsh.exe",
                r"\Device\Mup\server\share\pwsh.exe",
            ] {
                assert!(
                    !single_reparse(
                        r"C:\Bin\pwsh.exe",
                        r"C:\Bin\pwsh.exe",
                        FILE_ATTRIBUTE_REPARSE_POINT,
                        Some(remote_target),
                        None,
                    ),
                    "must reject remote target {remote_target}"
                );
            }
            assert!(!single_reparse(
                r"C:\Bin\RemoteLink\pwsh.exe",
                r"C:\Bin\RemoteLink",
                FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY,
                Some(r"\\?\UNC\server\share"),
                None,
            ));
            assert!(!single_reparse(
                r"C:\Bin\dfs_dir\pwsh.exe",
                r"C:\Bin\dfs_dir",
                FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY,
                None,
                Some(IO_REPARSE_TAG_DFS),
            ));
            assert!(single_reparse(
                r"C:\OneDrive\repo",
                r"C:\OneDrive",
                FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY,
                None,
                Some(IO_REPARSE_TAG_CLOUD),
            ));

            // Chained local symlink -> remote drive, symlink cycle, and valid relative local link.
            assert!(!is_local_reparse_chain_with(
                Path::new(r"C:\Bin\hop1.exe"),
                MAX_REPARSE_DEPTH,
                &mut |p| Some(
                    if p == Path::new(r"C:\Bin\hop1.exe") || p == Path::new(r"C:\Bin\hop2.exe") {
                        FILE_ATTRIBUTE_REPARSE_POINT
                    } else {
                        FILE_ATTRIBUTE_DIRECTORY
                    }
                ),
                &mut |p| match p.to_str() {
                    Some(r"C:\Bin\hop1.exe") => Some(PathBuf::from("hop2.exe")),
                    Some(r"C:\Bin\hop2.exe") => Some(PathBuf::from(r"Z:\Remote\pwsh.exe")),
                    _ => None,
                },
                &mut |_| None,
                &mut local_only,
            ));
            assert!(!is_local_reparse_chain_with(
                Path::new(r"C:\Bin\loop_a.exe"),
                MAX_REPARSE_DEPTH,
                &mut |p| Some(
                    if p == Path::new(r"C:\Bin\loop_a.exe") || p == Path::new(r"C:\Bin\loop_b.exe")
                    {
                        FILE_ATTRIBUTE_REPARSE_POINT
                    } else {
                        FILE_ATTRIBUTE_DIRECTORY
                    }
                ),
                &mut |p| Some(PathBuf::from(if p == Path::new(r"C:\Bin\loop_a.exe") {
                    r"C:\Bin\loop_b.exe"
                } else {
                    r"C:\Bin\loop_a.exe"
                })),
                &mut |_| None,
                &mut local_only,
            ));
            assert!(is_local_reparse_chain_with(
                Path::new(r"C:\Apps\Shims\pwsh.exe"),
                MAX_REPARSE_DEPTH,
                &mut |p| Some(match p.to_str() {
                    Some(r"C:\Apps\Shims\pwsh.exe") => FILE_ATTRIBUTE_REPARSE_POINT,
                    Some(r"C:\Apps\Real\pwsh.exe") => FILE_ATTR_NORMAL,
                    _ => FILE_ATTRIBUTE_DIRECTORY,
                }),
                &mut |p| (p == Path::new(r"C:\Apps\Shims\pwsh.exe"))
                    .then(|| PathBuf::from(r"..\Real\pwsh.exe")),
                &mut |_| None,
                &mut local_only,
            ));

            // Real filesystem symlink-to-UNC check (rejected before canonicalize).
            let root = fleet_test_tempdir::tempdir().expect("tempdir");
            let unc_exe_link = root.path().join("pwsh.exe");
            match std::os::windows::fs::symlink_file(r"\\192.0.2.1\share\pwsh.exe", &unc_exe_link) {
                Ok(()) => {
                    assert!(!is_local_reparse_chain(&unc_exe_link));
                    let pwsh_candidate = WIN_CANDIDATES
                        .iter()
                        .find(|entry| entry.id == "pwsh")
                        .expect("pwsh candidate");
                    let roots = WinRoots {
                        system_root: None,
                        local_app_data: None,
                        program_files: None,
                        program_files_x86: None,
                        path_dirs: vec![root.path().to_path_buf()],
                    };
                    assert!(matches!(
                        validate_candidate_with_roots(pwsh_candidate, &unc_exe_link, &roots),
                        Err(LaunchError::Unavailable)
                    ));
                    let unc_dir_link = root.path().join("unc_wt");
                    std::os::windows::fs::symlink_dir(r"\\192.0.2.1\share", &unc_dir_link)
                        .expect("create UNC dir symlink");
                    assert!(!is_local_reparse_chain(&unc_dir_link));
                    assert!(prepare_windows_cwd(&unc_dir_link).is_err());
                }
                Err(error) if error.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD) => {}
                Err(error) => panic!("unexpected symlink_file error: {error}"),
            }

            // Handle-based cwd walk rejects regular files, NTFS junctions, and moved paths.
            let real_dir = root.path().join("real_target");
            std::fs::create_dir_all(real_dir.join("sub")).expect("create real target");
            let regular_file = root.path().join("not_a_dir.txt");
            std::fs::write(&regular_file, b"x").expect("write regular file");
            assert!(prepare_windows_cwd(&regular_file).is_err());

            let junction = root.path().join("junc_target");
            {
                #[expect(
                    unsafe_code,
                    reason = "DeviceIoControl creates a test NTFS mount point"
                )]
                #[link(name = "kernel32")]
                unsafe extern "system" {
                    fn DeviceIoControl(
                        h: *mut c_void,
                        code: u32,
                        ib: *const u8,
                        il: u32,
                        ob: *mut c_void,
                        ol: u32,
                        br: *mut u32,
                        ov: *mut c_void,
                    ) -> i32;
                }
                std::fs::create_dir(&junction).expect("create junction dir");
                let print = win_fs::strip_verbatim(
                    &std::fs::canonicalize(&real_dir)
                        .expect("canon target")
                        .to_string_lossy(),
                );
                let sub = format!(r"\??\{print}");
                let (sw, pw): (Vec<u16>, Vec<u16>) = (
                    OsStr::new(&sub).encode_wide().collect(),
                    OsStr::new(&print).encode_wide().collect(),
                );
                let (sb, pb) = (
                    u16::try_from(sw.len() * 2).expect("sb"),
                    u16::try_from(pw.len() * 2).expect("pb"),
                );
                let mut buf = Vec::from(0xA000_0003u32.to_le_bytes());
                for w in [8u16 + sb + 2 + pb + 2, 0, 0, sb, sb + 2, pb] {
                    buf.extend_from_slice(&w.to_le_bytes());
                }
                for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
                    buf.extend_from_slice(&u.to_le_bytes());
                }
                let jh = OpenOptions::new()
                    .write(true)
                    .share_mode(win_fs::SHARE_ALL)
                    .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                    .open(&junction)
                    .expect("open junction dir");
                let mut ret = 0u32;
                #[expect(
                    unsafe_code,
                    reason = "FSCTL_SET_REPARSE_POINT sets test NTFS junction"
                )]
                // SAFETY: `jh` is a valid handle and `buf` is a valid mount-point buffer.
                let ok = unsafe {
                    DeviceIoControl(
                        jh.as_raw_handle(),
                        0x0009_00A4,
                        buf.as_ptr(),
                        u32::try_from(buf.len()).expect("len"),
                        ptr::null_mut(),
                        0,
                        &raw mut ret,
                        ptr::null_mut(),
                    )
                };
                assert_ne!(ok, 0, "create NTFS junction");
            }
            assert!(prepare_windows_cwd(&junction).is_err());
            assert!(prepare_windows_cwd(&junction.join("sub")).is_err());
            std::fs::remove_dir(&junction).expect("remove test junction");

            let move_src = root.path().join("move_src");
            let move_dst = root.path().join("move_dst");
            std::fs::create_dir_all(&move_src).expect("create movable dir");
            assert!(
                prepare_windows_cwd_with_hook(&move_src, || {
                    std::fs::rename(&move_src, &move_dst).expect("rename directory while open");
                })
                .is_err(),
                "moved directory must be rejected by handle final-path check"
            );
            if let Some(short_alias) = short_path_name(&real_dir)
                && !win_fs::path_eq_ci(&short_alias, &real_dir)
            {
                let from_short =
                    prepare_windows_cwd(&short_alias).expect("accept verified 8.3 short alias");
                assert!(win_fs::path_eq_ci(&from_short.display, &real_dir));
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
