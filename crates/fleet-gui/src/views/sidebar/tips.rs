//! What the sidebar's row marks mean, as rich tooltips.
//!
//! Most marks hold a [`RowTip`]: a few integers copied from the model. Their
//! words are made by [`RowTip::tooltip`] only when GPUI builds the tooltip,
//! after the pointer has rested on the mark. PR marks instead use cached
//! strings from the model. Every sentence says what the daemon computes: the
//! counts come from `git status --porcelain=v2` and the session counters
//! (`model::Counts`), ahead and behind are against the branch's upstream.

use std::fmt::Write as _;

use fleet_core::model::{DelegationWait, WorktreeStatus};

use gpui::{
    AnyView, App, AppContext as _, IntoElement, ParentElement as _, Render, SharedString,
    Styled as _, Window, div, px,
};

use crate::{
    model::{PrMark, SessionRow},
    theme::Theme,
    ui::{HarnessMark, Icon, IconName, IconSize, Tooltip, TooltipCard, space},
};

/// The pin mark's text, and its accessible label.
pub(super) const PINNED: &str = "Pinned";

/// The pin mark's explanation, built only when its tooltip is shown: the pin,
/// and, for a row another session created, that origin too, each line led by
/// its mark so the person can tell the two marks apart.
pub(super) fn pin_tooltip(origin: Option<Tooltip>, cx: &mut App) -> AnyView {
    #[cfg(feature = "headless")]
    cx.set_global(crate::ui::ShownTooltip(Some(Tooltip::plain(
        origin.as_ref().map_or_else(
            || SharedString::from(PINNED),
            |o| format!("{PINNED}\n{}", o.title().unwrap_or(o.body())).into(),
        ),
    ))));
    cx.new(|_| GutterTip { origin }).into()
}

/// See [`pin_tooltip`].
struct GutterTip {
    origin: Option<Tooltip>,
}

impl Render for GutterTip {
    fn render(&mut self, _: &mut Window, cx: &mut gpui::Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        // The text may shrink below its own width, so a long line wraps
        // inside the card instead of running past its edge.
        let line = |icon, text: SharedString| {
            div()
                .flex()
                .items_center()
                .gap(px(space::TIGHT))
                .child(
                    div()
                        .flex_none()
                        .child(Icon::new(icon).size(IconSize::Xs).color(t.fg_tertiary)),
                )
                .child(div().min_w_0().flex_1().child(text))
        };
        let mut body = div()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(line(IconName::Pin, PINNED.into()));
        if let Some(origin) = &self.origin {
            body = body.child(line(
                IconName::Bot,
                origin.title().unwrap_or(origin.body()).clone(),
            ));
            if origin.title().is_some() {
                body = body.child(
                    div()
                        .text_color(t.fg_secondary)
                        .child(origin.body().clone()),
                );
            }
        }
        TooltipCard::new(Tooltip::plain("")).body(body)
    }
}

/// The origin mark's explanation, built only when its tooltip is shown.
pub(super) fn origin_tooltip(parent: Option<&SessionRow>, age: &str) -> Tooltip {
    match parent {
        Some(parent) if parent.hidden => Tooltip::titled(
            format!(
                "Created by {} ({}) · {age}",
                parent.title,
                HarnessMark::harness_name(&parent.harness),
            ),
            "Its tab is closed. Click to reopen it.",
        ),
        Some(parent) => Tooltip::plain(format!(
            "Created by {} ({}) · {age}",
            parent.title,
            HarnessMark::harness_name(&parent.harness),
        )),
        None => Tooltip::titled(
            format!("Created by another session · {age}"),
            "That session is closed or not loaded. Click to reopen it.",
        ),
    }
}

/// The PR tooltip uses strings cached by the model when the PR arrives.
pub(super) fn pull_request_tooltip(mark: &PrMark) -> Tooltip {
    Tooltip::titled(mark.tooltip_title.clone(), mark.tooltip_body.clone())
}

/// Title of the dirty mark's tooltip, and its accessible label.
pub(super) const CHANGES_TITLE: &str = "Uncommitted changes";

/// Title of the background-work mark's tooltip, and its accessible label.
pub(super) const BACKGROUND_TITLE: &str = "Background work";

/// The container a roll-up counts the sessions of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Project,
    Worktree,
}

impl Scope {
    const fn noun(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Worktree => "worktree",
        }
    }
}

/// A worktree's uncommitted changes: its working-tree counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Changes {
    staged: u32,
    unstaged: u32,
    untracked: u32,
    conflicted: u32,
    /// A rebase is in progress: the conflicts are where it stopped.
    rebasing: bool,
    /// The checkout was not found when last looked for: the counts are from
    /// before it vanished.
    missing: bool,
}

impl Changes {
    pub(super) fn of(status: &WorktreeStatus) -> Self {
        Self {
            staged: status.staged,
            unstaged: status.unstaged,
            untracked: status.untracked,
            conflicted: status.conflicted,
            rebasing: status.rebasing.is_some(),
            missing: status.missing,
        }
    }

    /// The non-zero counts on one line (the worktree page's words, in its
    /// order), what they mean, then the conflicts. A checkout that is missing
    /// says so instead: its counts are from its last scan.
    fn explanation(self) -> String {
        let mut text = String::new();
        for (n, what) in [
            (self.staged, "staged"),
            (self.unstaged, "unstaged"),
            (self.untracked, "untracked"),
            (self.conflicted, "conflicted"),
        ] {
            if n == 0 {
                continue;
            }
            if !text.is_empty() {
                text.push_str(" \u{b7} ");
            }
            text.push_str(&grouped(n));
            text.push(' ');
            text.push_str(what);
        }
        if self.missing {
            text.push_str("\nThe checkout was not found, so these counts are from its last scan.");
            return text;
        }
        text.push_str(
            "\nFiles in this worktree differ from its last commit. They stay until \
             someone commits or discards them.",
        );
        let n = self.conflicted;
        if n > 0 {
            // Writing to a `String` cannot fail.
            let _ = if self.rebasing {
                write!(
                    text,
                    " A rebase stopped on {}: resolve {}, then continue or abort the rebase.",
                    count(n, "conflicted file", "conflicted files"),
                    one_of(n, "it", "them"),
                )
            } else {
                write!(
                    text,
                    " {} merge conflicts to resolve before {} can be committed.",
                    count(n, "file has", "files have"),
                    one_of(n, "it", "they"),
                )
            };
        }
        text
    }
}

/// What one mark on a sidebar row means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowTip {
    /// A worktree's orange dirty mark.
    Changes(Changes),
    /// Commits on the branch that its upstream lacks (the up arrow).
    Ahead(u32),
    /// Commits on the upstream that the branch lacks (the down arrow).
    Behind(u32),
    /// The `attached` badge.
    Attached,
    /// The clock on a closed project or worktree: how many of its sessions
    /// hold background work.
    Background { scope: Scope, sessions: u32 },
    /// The clock on a closed session tree: a delegate below holds some.
    BackgroundBelow,
    /// A worktree's `N live`.
    Live(u32),
    /// A project's `N wt · N live`.
    ProjectTotals { worktrees: u32, live: u32 },
    /// The orange capsule: sessions waiting on the user (blocked on an
    /// approval or a question, or holding a proposed plan to review).
    Attention { scope: Scope, sessions: u32 },
    /// A session's delegate count.
    Delegates(u32),
    /// The dashed glyph of a delegate waiting for admission: what it waits
    /// for.
    Queued(DelegationWait),
    /// The delegate of this row, or one below this closed row, shows no sign
    /// of work.
    Silence,
}

impl RowTip {
    /// The tooltip. `upstream` is the branch's upstream (`origin/main`),
    /// read from the model when the tooltip is built; only the ahead and
    /// behind marks name it.
    pub(super) fn tooltip(self, upstream: Option<&str>) -> Tooltip {
        let (title, body) = self.text(upstream);
        Tooltip::titled(title, body)
    }

    fn text(self, upstream: Option<&str>) -> (&'static str, String) {
        const LIVE: &str = "a harness process: starting, idle, running or needing you";
        const NOT_LIVE: &str = "Parked, stopped and failed sessions are not counted.";
        let tracked = || {
            upstream.map_or_else(
                || "the branch it tracks".to_owned(),
                |u| format!("{u}, the branch it tracks"),
            )
        };
        match self {
            Self::Changes(changes) => (CHANGES_TITLE, changes.explanation()),
            Self::Ahead(n) => (
                "Ahead of upstream",
                format!(
                    "This branch has {} not yet on {}.",
                    count(n, "commit", "commits"),
                    tracked(),
                ),
            ),
            Self::Behind(n) => (
                "Behind upstream",
                format!(
                    "This branch is missing {} from {}, as of the last fetch.",
                    count(n, "commit", "commits"),
                    tracked(),
                ),
            ),
            Self::Attached => (
                "Attached worktree",
                "A worktree from your own repository that fleet tracks but did not \
                 create. Fleet never deletes it: Detach stops tracking it and leaves the \
                 checkout and its branch as they are."
                    .to_owned(),
            ),
            Self::Background { scope, sessions } => (
                BACKGROUND_TITLE,
                format!(
                    "{} in this {} {} background tasks running, such as shell jobs or \
                     agents {} started.",
                    count(sessions, "session", "sessions"),
                    scope.noun(),
                    one_of(sessions, "has", "have"),
                    one_of(sessions, "it", "they"),
                ),
            ),
            Self::BackgroundBelow => (
                BACKGROUND_TITLE,
                "A delegate under this session is starting, running, awaiting approval or \
                 holding background tasks."
                    .to_owned(),
            ),
            Self::Live(n) => (
                "Live sessions",
                format!(
                    "{} in this worktree {} {LIVE}. {NOT_LIVE}",
                    count(n, "session", "sessions"),
                    one_of(n, "holds", "hold"),
                ),
            ),
            Self::ProjectTotals { worktrees, live } => (
                "Worktrees and live sessions",
                format!(
                    "This project has {} in fleet. {} {LIVE}. {NOT_LIVE}",
                    count(worktrees, "worktree", "worktrees"),
                    match live {
                        0 => "None of its sessions holds".to_owned(),
                        1 => "1 of its sessions holds".to_owned(),
                        n => format!("{} of its sessions hold", grouped(n)),
                    },
                ),
            ),
            Self::Attention { scope, sessions } => (
                "Needs you",
                format!(
                    "{} in this {} {} for you to answer an approval, a question or a \
                     proposed plan.",
                    count(sessions, "session", "sessions"),
                    scope.noun(),
                    one_of(sessions, "is waiting", "are waiting"),
                ),
            ),
            Self::Delegates(n) => (
                "Delegates",
                format!(
                    "This session handed work to {}, its delegates. Their own \
                     delegates are not counted here.",
                    count(n, "other session", "other sessions"),
                ),
            ),
            Self::Queued(wait) => (QUEUED_TITLE, queued_explanation(wait).to_owned()),
            Self::Silence => (
                SILENCE_TITLE,
                "A delegate here has shown no sign of work for hours. Fleet does not see what \
                 it waits for: a long command, a timer or a person can be the reason. Look at \
                 its chat, then wait, write to it or stop it."
                    .to_owned(),
            ),
        }
    }
}

/// Title of the no-sign-of-work mark's tooltip, and its accessible label.
pub(super) const SILENCE_TITLE: &str = "No sign of work";

/// Title of the queued glyph's tooltip.
pub(super) const QUEUED_TITLE: &str = "Queued";

/// What a waiting delegate waits for, and what starts it: the limit by the
/// name Settings > Limits and `fleet daemon limits` use.
const fn queued_explanation(wait: DelegationWait) -> &'static str {
    match wait {
        DelegationWait::LiveSessions => {
            "Waiting for a live session: every one of the daemon's live sessions \
             (max_live_sessions) is in use. It starts by itself, in the order it was \
             queued, when one frees or the limit is raised; your own sessions go \
             first."
        }
        DelegationWait::TreeConcurrency => {
            "Waiting for a delegate slot: its top-level session already runs as many \
             delegates at once as allowed (max_tree_concurrency). It starts by itself, \
             in order, when one of them finishes or the limit is raised."
        }
        DelegationWait::Other => {
            "Waiting to be admitted by the daemon. It starts by itself, in order."
        }
    }
}

/// `one` when `n` is 1, else `many`.
const fn one_of(n: u32, one: &'static str, many: &'static str) -> &'static str {
    if n == 1 { one } else { many }
}

/// `n` and the noun that agrees with it: `1 commit`, `1,204 commits`.
fn count(n: u32, one: &str, many: &str) -> String {
    format!("{} {}", grouped(n), if n == 1 { one } else { many })
}

/// `12345` -> `"12,345"`: counts group their thousands.
fn grouped(n: u32) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changes(staged: u32, unstaged: u32, untracked: u32, conflicted: u32) -> Changes {
        Changes {
            staged,
            unstaged,
            untracked,
            conflicted,
            rebasing: false,
            missing: false,
        }
    }

    fn body(tip: RowTip, upstream: Option<&str>) -> String {
        let tooltip = tip.tooltip(upstream);
        tooltip.body().to_string()
    }

    fn title(tip: RowTip) -> String {
        let tooltip = tip.tooltip(None);
        tooltip.title().map(ToString::to_string).unwrap_or_default()
    }

    const MEANING: &str = "Files in this worktree differ from its last commit. They stay \
                           until someone commits or discards them.";

    #[test]
    fn changes_list_the_non_zero_counts_in_the_worktree_pages_order() {
        let tip = RowTip::Changes(changes(1, 2, 3, 0));
        assert_eq!(title(tip), "Uncommitted changes");
        assert_eq!(
            body(tip, None),
            format!("1 staged \u{b7} 2 unstaged \u{b7} 3 untracked\n{MEANING}")
        );
    }

    #[test]
    fn zero_counts_are_left_out() {
        assert_eq!(
            body(RowTip::Changes(changes(0, 0, 4, 0)), None),
            format!("4 untracked\n{MEANING}")
        );
        assert_eq!(
            body(RowTip::Changes(changes(0, 7, 0, 0)), None),
            format!("7 unstaged\n{MEANING}")
        );
    }

    #[test]
    fn counts_group_their_thousands() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(999), "999");
        assert_eq!(grouped(1_000), "1,000");
        assert_eq!(grouped(12_345), "12,345");
        assert_eq!(grouped(1_234_567), "1,234,567");
        assert!(
            body(RowTip::Changes(changes(0, 0, 12_040, 0)), None).starts_with("12,040 untracked\n")
        );
    }

    #[test]
    fn conflicts_are_counted_and_explained_in_the_singular_and_plural() {
        assert_eq!(
            body(RowTip::Changes(changes(2, 0, 0, 1)), None),
            format!(
                "2 staged \u{b7} 1 conflicted\n{MEANING} 1 file has merge conflicts to \
                 resolve before it can be committed."
            )
        );
        assert_eq!(
            body(RowTip::Changes(changes(0, 0, 0, 3)), None),
            format!(
                "3 conflicted\n{MEANING} 3 files have merge conflicts to resolve before \
                 they can be committed."
            )
        );
    }

    #[test]
    fn conflicts_in_a_rebase_say_the_rebase_stopped_on_them() {
        let one = Changes {
            rebasing: true,
            ..changes(0, 0, 0, 1)
        };
        assert_eq!(
            body(RowTip::Changes(one), None),
            format!(
                "1 conflicted\n{MEANING} A rebase stopped on 1 conflicted file: resolve it, \
                 then continue or abort the rebase."
            )
        );
        let two = Changes {
            rebasing: true,
            ..changes(1, 0, 0, 2)
        };
        assert!(body(RowTip::Changes(two), None).ends_with(
            "A rebase stopped on 2 conflicted files: resolve them, then continue or abort \
             the rebase."
        ));
        // A rebase with nothing in conflict adds nothing.
        let clean = Changes {
            rebasing: true,
            ..changes(1, 0, 0, 0)
        };
        assert_eq!(
            body(RowTip::Changes(clean), None),
            format!("1 staged\n{MEANING}")
        );
    }

    #[test]
    fn changes_are_read_from_the_status() {
        let status = WorktreeStatus {
            staged: 1,
            unstaged: 2,
            untracked: 3,
            conflicted: 4,
            rebasing: Some("main".into()),
            ..WorktreeStatus::default()
        };
        assert_eq!(
            Changes::of(&status),
            Changes {
                rebasing: true,
                ..changes(1, 2, 3, 4)
            }
        );
    }

    #[test]
    fn ahead_and_behind_name_the_upstream_when_it_is_known() {
        assert_eq!(title(RowTip::Ahead(3)), "Ahead of upstream");
        assert_eq!(
            body(RowTip::Ahead(3), Some("origin/feat/x")),
            "This branch has 3 commits not yet on origin/feat/x, the branch it tracks."
        );
        assert_eq!(
            body(RowTip::Ahead(1), None),
            "This branch has 1 commit not yet on the branch it tracks."
        );
        assert_eq!(title(RowTip::Behind(2)), "Behind upstream");
        assert_eq!(
            body(RowTip::Behind(1), Some("origin/main")),
            "This branch is missing 1 commit from origin/main, the branch it tracks, as \
             of the last fetch."
        );
    }

    #[test]
    fn ahead_does_not_claim_to_wait_for_a_fetch() {
        // Local commits move `ahead` at once, and a push moves the
        // remote-tracking ref without a fetch: only `behind` waits on one.
        assert!(!body(RowTip::Ahead(2), Some("origin/main")).contains("fetch"));
        assert!(body(RowTip::Behind(2), Some("origin/main")).contains("fetch"));
    }

    #[test]
    fn a_missing_checkout_says_its_counts_are_from_its_last_scan() {
        let gone = Changes {
            missing: true,
            ..changes(2, 0, 0, 1)
        };
        assert_eq!(
            body(RowTip::Changes(gone), None),
            "2 staged \u{b7} 1 conflicted\nThe checkout was not found, so these counts are \
             from its last scan."
        );
        let status = WorktreeStatus {
            unstaged: 1,
            missing: true,
            ..WorktreeStatus::default()
        };
        assert!(Changes::of(&status).missing);
    }

    #[test]
    fn attached_says_fleet_never_deletes_it() {
        assert_eq!(title(RowTip::Attached), "Attached worktree");
        let text = body(RowTip::Attached, None);
        assert!(text.contains("Fleet never deletes it"));
        assert!(text.contains("Detach stops tracking it"));
    }

    #[test]
    fn background_counts_sessions_of_the_closed_row() {
        assert_eq!(
            body(
                RowTip::Background {
                    scope: Scope::Worktree,
                    sessions: 1
                },
                None
            ),
            "1 session in this worktree has background tasks running, such as shell jobs \
             or agents it started."
        );
        assert_eq!(
            body(
                RowTip::Background {
                    scope: Scope::Project,
                    sessions: 4
                },
                None
            ),
            "4 sessions in this project have background tasks running, such as shell \
             jobs or agents they started."
        );
        assert_eq!(title(RowTip::BackgroundBelow), "Background work");
        assert!(body(RowTip::BackgroundBelow, None).starts_with("A delegate under this session"));
    }

    #[test]
    fn live_counts_say_what_live_means() {
        assert_eq!(
            body(RowTip::Live(1), None),
            "1 session in this worktree holds a harness process: starting, idle, running \
             or needing you. Parked, stopped and failed sessions are not counted."
        );
        assert!(body(RowTip::Live(2), None).starts_with("2 sessions in this worktree hold "));
        let totals = |worktrees, live| RowTip::ProjectTotals { worktrees, live };
        assert_eq!(title(totals(1, 0)), "Worktrees and live sessions");
        assert!(
            body(totals(1, 0), None)
                .starts_with("This project has 1 worktree in fleet. None of its sessions holds ")
        );
        assert!(
            body(totals(3, 1), None).contains("3 worktrees in fleet. 1 of its sessions holds ")
        );
        assert!(body(totals(3, 5), None).contains(". 5 of its sessions hold "));
    }

    #[test]
    fn attention_and_delegates() {
        let attention = |sessions| RowTip::Attention {
            scope: Scope::Worktree,
            sessions,
        };
        assert_eq!(title(attention(1)), "Needs you");
        assert_eq!(
            body(attention(1), None),
            "1 session in this worktree is waiting for you to answer an approval, a question \
             or a proposed plan."
        );
        assert!(body(attention(2), None).starts_with("2 sessions in this worktree are waiting"));
        assert_eq!(title(RowTip::Delegates(1)), "Delegates");
        assert_eq!(
            body(RowTip::Delegates(1), None),
            "This session handed work to 1 other session, its delegates. Their own \
             delegates are not counted here."
        );
        assert!(body(RowTip::Delegates(6), None).contains("to 6 other sessions,"));
    }

    #[test]
    fn a_queued_delegate_names_the_limit_it_waits_for() {
        let live = RowTip::Queued(DelegationWait::LiveSessions);
        assert_eq!(title(live), "Queued");
        assert!(body(live, None).contains("(max_live_sessions)"));
        assert!(body(live, None).contains("your own sessions go first"));
        let tree = RowTip::Queued(DelegationWait::TreeConcurrency);
        assert!(body(tree, None).contains("(max_tree_concurrency)"));
    }
}
