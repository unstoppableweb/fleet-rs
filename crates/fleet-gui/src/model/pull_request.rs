//! Cached sidebar presentation for a worktree's pull request.

use std::fmt::Write as _;

use fleet_core::{
    Timestamp,
    pull_request::{ChecksState, MergeQueuePhase, PrGlyph, PullRequest, PullRequestState},
};
use gpui::SharedString;

use crate::{format, ui::IconName};

/// The semantic theme role for a pull request glyph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrInk {
    /// An open pull request.
    Success,
    /// A draft pull request.
    Draft,
    /// A pull request waiting in the merge queue.
    Warning,
    /// A merged pull request.
    Special,
    /// A closed, unmerged pull request.
    Destructive,
}

/// The pull request's precomputed sidebar glyph and rich-tooltip content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrMark {
    /// The Octicon for the pull request's state.
    pub icon: IconName,
    /// The theme role for the icon's ink.
    pub ink: PrInk,
    /// The title and number shown by the glyph's tooltip.
    pub tooltip_title: SharedString,
    /// The PR state and title used by assistive technology.
    pub accessible_label: SharedString,
    /// The state, checks and cached summary shown below the title.
    pub tooltip_body: SharedString,
}

impl PrMark {
    /// Builds the display cache once, when its source PR arrives.
    pub(super) fn of(pr: &PullRequest, now: Timestamp) -> Self {
        let (icon, ink) = match pr.glyph() {
            PrGlyph::Open => (IconName::GitPullRequest, PrInk::Success),
            PrGlyph::Draft => (IconName::GitPullRequestDraft, PrInk::Draft),
            PrGlyph::MergeQueue => (IconName::GitMergeQueue, PrInk::Warning),
            PrGlyph::Merged => (IconName::GitMerge, PrInk::Special),
            PrGlyph::Closed => (IconName::GitPullRequestClosed, PrInk::Destructive),
        };
        let tooltip_title = tooltip_title(pr);
        let accessible_label = accessible_label(pr, &tooltip_title);
        Self {
            icon,
            ink,
            tooltip_title: SharedString::from(tooltip_title),
            accessible_label: SharedString::from(accessible_label),
            tooltip_body: SharedString::from(tooltip_body(pr, now)),
        }
    }
}

fn tooltip_title(pr: &PullRequest) -> String {
    let title = truncate(&collapse_whitespace(&pr.title), 50);
    if title.is_empty() {
        format!("Pull request · #{}", pr.number)
    } else {
        format!("{title} · #{}", pr.number)
    }
}

fn accessible_label(pr: &PullRequest, tooltip_title: &str) -> String {
    let mut label = String::with_capacity(tooltip_title.len() + 32);
    match pr.glyph() {
        PrGlyph::Open => label.push_str("Open"),
        PrGlyph::Draft => label.push_str("Draft"),
        PrGlyph::MergeQueue => {
            label.push_str("In merge queue");
            if let Some(position) = pr.merge_queue.and_then(|entry| entry.position) {
                let _ = write!(label, " (#{position})");
            }
        }
        PrGlyph::Merged => label.push_str("Merged"),
        PrGlyph::Closed => label.push_str("Closed"),
    }
    let _ = write!(label, ": {tooltip_title}");
    label
}

fn tooltip_body(pr: &PullRequest, now: Timestamp) -> String {
    let mut body = String::with_capacity(180);
    let queued = match pr.state {
        PullRequestState::Open | PullRequestState::Draft => pr.merge_queue,
        PullRequestState::Merged | PullRequestState::Closed => None,
    };

    if let Some(entry) = queued {
        body.push_str("In merge queue");
        if let Some(position) = entry.position {
            let _ = write!(body, " (#{position})");
        }
        if let Some(phase) = queue_phase_label(entry.phase) {
            append_detail(&mut body, phase);
        }
    } else {
        body.push_str(match pr.state {
            PullRequestState::Open => "Open",
            PullRequestState::Draft => "Draft",
            PullRequestState::Merged => "Merged",
            PullRequestState::Closed => "Closed",
        });
    }

    if let Some(checks) = pr.checks {
        append_detail(
            &mut body,
            match checks {
                ChecksState::Passing => "Checks passing",
                ChecksState::Failing => "Checks failing",
                ChecksState::Pending => "Checks running",
            },
        );
    }

    let preview = truncate(&collapse_whitespace(&pr.body_preview), 120);
    if !preview.is_empty() {
        let _ = write!(body, " · Description: {preview}");
    }
    if let Some(author) = &pr.author {
        let _ = write!(body, " · @{author}");
    }
    let updated = format::ago(pr.updated_at, now);
    let _ = write!(body, " · Updated {updated}");
    body
}

fn queue_phase_label(phase: MergeQueuePhase) -> Option<&'static str> {
    match phase {
        MergeQueuePhase::Queued => Some("Waiting in queue"),
        MergeQueuePhase::AwaitingChecks => Some("Awaiting queue checks"),
        MergeQueuePhase::Mergeable => Some("Queue checks passed"),
        MergeQueuePhase::Locked => Some("Locked for merge"),
        MergeQueuePhase::Unmergeable => Some("Can't merge from queue"),
        MergeQueuePhase::Unknown => None,
    }
}

fn append_detail(body: &mut String, detail: &str) {
    body.push_str(" · ");
    body.push_str(detail);
}

fn collapse_whitespace(text: &str) -> String {
    let mut words = text.split_whitespace();
    let Some(first) = words.next() else {
        return String::new();
    };
    let mut collapsed = String::with_capacity(text.len());
    collapsed.push_str(first);
    for word in words {
        collapsed.push(' ');
        collapsed.push_str(word);
    }
    collapsed
}

fn truncate(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let mut truncated: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        truncated.push('…');
    }
    truncated
}
