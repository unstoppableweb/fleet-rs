//! Icons: the app's icon manifest as a Rust enum.
//!
//! Every glyph is a vendored SVG under `assets/icons/`, embedded in the binary
//! and served to GPUI by [`Assets`](crate::assets::Assets). Git concepts come
//! from Primer Octicons, everything else from Lucide (2px stroke); the vendor
//! marks (Claude, `OpenAI`, Antigravity) are filled single paths. To add one:
//! vendor the SVG with `assets/icons/vendor.py`, add a row to the `icons!` list
//! below; a test fails if a file and the list disagree.

use gpui::{
    App, Hsla, IntoElement, RenderOnce, SharedString, Styled as _, Transformation, Window, px, svg,
};

use crate::theme::Theme;

/// The icon scale (Canopy `size`). An icon with no size is [`IconSize::Sm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IconSize {
    /// 12px: badge glyphs and small chevrons.
    Xs,
    /// 14px: the default for buttons, menus, rows and icons in text.
    #[default]
    Sm,
    /// 16px: a compact icon control's true glyph.
    Md,
    /// 18px: larger controls.
    Lg,
    /// 20px: toolbar and navigation icons.
    Xl,
    /// 24px: large standalone icons.
    Xxl,
}

impl IconSize {
    /// The drawn size in px.
    #[must_use]
    pub const fn px(self) -> f32 {
        match self {
            Self::Xs => 12.0,
            Self::Sm => 14.0,
            Self::Md => 16.0,
            Self::Lg => 18.0,
            Self::Xl => 20.0,
            Self::Xxl => 24.0,
        }
    }
}

macro_rules! icons {
    ($($(#[$doc:meta])* $variant:ident => $set:literal / $file:literal,)+) => {
        /// An icon from the manifest.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum IconName {
            $($(#[$doc])* $variant,)+
        }

        impl IconName {
            /// Every icon, in manifest order.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The asset path of the 2px-stroke glyph.
            #[must_use]
            pub const fn path(self) -> &'static str {
                match self {
                    $(Self::$variant => concat!("icons/", $set, "/", $file, ".svg"),)+
                }
            }

            /// The asset path of the thin (1.5px stroke) glyph, for 12px marks.
            /// Octicons are filled shapes, so they have no thin variant.
            #[must_use]
            pub const fn thin_path(self) -> &'static str {
                match self {
                    $(Self::$variant => concat!("icons/", $set, "/", $file, ".svg?stroke=1.5"),)+
                }
            }

            /// The embedded SVG source.
            #[must_use]
            pub const fn svg(self) -> &'static str {
                match self {
                    $(Self::$variant => include_str!(concat!(
                        "../../assets/icons/", $set, "/", $file, ".svg"
                    )),)+
                }
            }
        }
    };
}

icons! {
    // Lucide.
    /// Behind.
    ArrowDown => "lucide" / "arrow-down",
    /// Harness handoff.
    ArrowRightLeft => "lucide" / "arrow-right-left",
    /// Ahead.
    ArrowUp => "lucide" / "arrow-up",
    /// Agent / session.
    Bot => "lucide" / "bot",
    /// Done.
    Check => "lucide" / "check",
    /// Expanded disclosure.
    ChevronDown => "lucide" / "chevron-down",
    /// Collapsed disclosure.
    ChevronRight => "lucide" / "chevron-right",
    /// Warning on a circle.
    CircleAlert => "lucide" / "circle-alert",
    /// Done (status glyph).
    CircleCheck => "lucide" / "circle-check",
    /// Queued (status glyph).
    CircleDashed => "lucide" / "circle-dashed",
    /// Needs you (status glyph).
    CircleHelp => "lucide" / "circle-help",
    /// Paused (status glyph).
    CirclePause => "lucide" / "circle-pause",
    /// Cancelled (status glyph).
    CircleStop => "lucide" / "circle-stop",
    /// Failed (status glyph).
    CircleX => "lucide" / "circle-x",
    /// A folder that is not a repository.
    Folder => "lucide" / "folder",
    /// Information.
    Info => "lucide" / "info",
    /// The running spinner.
    LoaderCircle => "lucide" / "loader-circle",
    /// Switch to dark.
    Moon => "lucide" / "moon",
    /// Delegation: a session's subagents.
    Network => "lucide" / "network",
    /// The sidebar.
    PanelLeft => "lucide" / "panel-left",
    /// Attach a file; an attached file.
    Paperclip => "lucide" / "paperclip",
    /// An attached image.
    Image => "lucide" / "image",
    /// Focus Mode.
    Focus => "lucide" / "focus",
    /// A message from a board (a labelled CLI sender).
    SquareKanban => "lucide" / "square-kanban",
    /// The sidebar's filter menu.
    ListFilter => "lucide" / "list-filter",
    /// Pause.
    Pause => "lucide" / "pause",
    /// A pinned worktree or session; Pin in a row menu.
    Pin => "lucide" / "pin",
    /// Unpin in a row menu.
    PinOff => "lucide" / "pin-off",
    /// Play.
    Play => "lucide" / "play",
    /// New.
    Plus => "lucide" / "plus",
    /// Refresh.
    RefreshCw => "lucide" / "refresh-cw",
    /// Search.
    Search => "lucide" / "search",
    /// Settings.
    Settings => "lucide" / "settings",
    /// Waiting on background work (status glyph); a clock.
    Clock => "lucide" / "clock",
    /// Stop.
    Square => "lucide" / "square",
    /// Switch to light.
    Sun => "lucide" / "sun",
    /// A terminal.
    Terminal => "lucide" / "terminal",
    /// A warning.
    TriangleAlert => "lucide" / "triangle-alert",
    /// Close, remove.
    X => "lucide" / "x",
    /// Reasoning.
    Brain => "lucide" / "brain",
    /// Back, previous.
    ChevronLeft => "lucide" / "chevron-left",
    /// More actions.
    Ellipsis => "lucide" / "ellipsis",
    /// Edit a file (tool kind).
    FilePen => "lucide" / "file-pen",
    /// Read a file (tool kind).
    FileText => "lucide" / "file-text",
    /// Fetch from the network (tool kind).
    Globe => "lucide" / "globe",
    /// A plan's checklist.
    ListChecks => "lucide" / "list-checks",
    /// Rename.
    Pencil => "lucide" / "pencil",
    /// Plugins and skills.
    Puzzle => "lucide" / "puzzle",
    /// Reopen.
    RotateCcw => "lucide" / "rotate-ccw",
    /// Delete, remove.
    Trash2 => "lucide" / "trash-2",
    /// Any other tool.
    Wrench => "lucide" / "wrench",
    // Primer Octicons: Git and GitHub concepts only.
    /// Merge conflict (GitHub shows `alert`, never `git-merge`).
    Alert => "octicons" / "alert",
    /// A file diff.
    FileDiff => "octicons" / "file-diff",
    /// Modified in the working tree.
    DiffModified => "octicons" / "diff-modified",
    /// A branch; also the worktree.
    GitBranch => "octicons" / "git-branch",
    /// A commit.
    GitCommit => "octicons" / "git-commit",
    /// Merged.
    GitMerge => "octicons" / "git-merge",
    /// In GitHub's merge queue.
    GitMergeQueue => "octicons" / "git-merge-queue",
    /// A pull request.
    GitPullRequest => "octicons" / "git-pull-request",
    /// A closed, unmerged pull request.
    GitPullRequestClosed => "octicons" / "git-pull-request-closed",
    /// A draft pull request.
    GitPullRequestDraft => "octicons" / "git-pull-request-draft",
    /// A repository: a fleet project.
    Repo => "octicons" / "repo",
    /// A fork.
    RepoForked => "octicons" / "repo-forked",
    // Vendor marks: the Claude, OpenAI and Antigravity logos, only to say
    // which harness runs a session (`HarnessMark`). Single-path, monochrome,
    // tinted like any other icon; provenance in `assets/SOURCES.txt`.
    /// The Claude mark: the Claude Code harness.
    ClaudeMark => "marks" / "claude",
    /// The `OpenAI` mark: the Codex harness.
    OpenAiMark => "marks" / "openai",
    /// The Antigravity mark: the `antigravity` ACP agent (`agy`).
    AntigravityMark => "marks" / "antigravity",
}

/// One icon at one size.
#[derive(IntoElement)]
pub struct Icon {
    name: IconName,
    size: IconSize,
    color: Option<Hsla>,
    spin: bool,
}

impl Icon {
    /// An icon at the default size, in `fg-secondary`.
    #[must_use]
    pub const fn new(name: IconName) -> Self {
        Self {
            name,
            size: IconSize::Sm,
            color: None,
            spin: false,
        }
    }

    /// Sets the size from the scale.
    #[must_use]
    pub const fn size(mut self, size: IconSize) -> Self {
        self.size = size;
        self
    }

    /// Sets the ink (a theme role).
    #[must_use]
    pub const fn color(mut self, color: Hsla) -> Self {
        self.color = Some(color);
        self
    }

    /// Turns the glyph continuously. Only for a genuinely running process; the
    /// element is static when the OS asks for reduced motion.
    #[must_use]
    pub const fn spin(mut self) -> Self {
        self.spin = true;
        self
    }
}

impl RenderOnce for Icon {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let color = self
            .color
            .unwrap_or_else(|| cx.global::<Theme>().fg_secondary);
        let px_size = self.size.px();
        // Lucide draws a 2px stroke on the 24 grid: at 12px that is a hairline,
        // so small marks use the 1.5px variant like Canopy's `drawnStrokeWidth`.
        let path: SharedString = if self.size == IconSize::Xs && self.name.is_stroked() {
            self.name.thin_path().into()
        } else {
            self.name.path().into()
        };
        let glyph = svg()
            .flex_none()
            .size(px(px_size))
            .path(path)
            .text_color(color);
        if self.spin && !cx.reduce_motion() {
            use gpui::{Animation, AnimationExt as _, percentage};
            glyph
                .with_animation(
                    "icon-spin",
                    Animation::new(std::time::Duration::from_millis(1200)).repeat(),
                    |svg, delta| svg.with_transformation(Transformation::rotate(percentage(delta))),
                )
                .into_any_element()
        } else {
            glyph.into_any_element()
        }
    }
}

impl IconName {
    /// Whether the glyph is a Lucide stroke drawing (as opposed to a filled
    /// Octicon shape).
    #[must_use]
    pub fn is_stroked(self) -> bool {
        self.path().starts_with("icons/lucide/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_icon_is_an_svg_with_a_unique_path() {
        let mut seen = std::collections::HashSet::new();
        for icon in IconName::ALL {
            assert!(icon.svg().contains("<svg"), "{icon:?} is not an svg");
            assert!(seen.insert(icon.path()), "{icon:?} duplicates a path");
        }
    }

    /// The vendored directory and the enum list the same files.
    #[test]
    fn manifest_matches_the_vendored_files() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/icons");
        let mut on_disk = Vec::new();
        for set in ["lucide", "octicons", "marks"] {
            for entry in std::fs::read_dir(root.join(set)).expect("icon dir") {
                let name = entry.expect("entry").file_name();
                on_disk.push(format!("icons/{set}/{}", name.to_string_lossy()));
            }
        }
        let mut listed: Vec<String> = IconName::ALL.iter().map(|i| i.path().to_owned()).collect();
        on_disk.sort();
        listed.sort();
        assert_eq!(on_disk, listed);
    }

    #[test]
    fn git_concepts_use_octicons() {
        for icon in [
            IconName::GitBranch,
            IconName::GitCommit,
            IconName::GitMerge,
            IconName::GitMergeQueue,
            IconName::GitPullRequest,
            IconName::GitPullRequestClosed,
            IconName::GitPullRequestDraft,
            IconName::Repo,
        ] {
            assert!(!icon.is_stroked(), "{icon:?} must be an Octicon");
        }
    }
}
