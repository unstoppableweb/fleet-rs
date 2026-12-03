# Principles

Read before starting a new screen. Back to [DESIGN.md](../../DESIGN.md).

## Product character

- Prefer useful density over both emptiness and cramped compression. Fleet is
  denser than Canopy by necessity; it is never denser than the row heights and
  type scale here.
- Prefer structure, alignment and typography over decoration.
- Keep the primary task dominant and supporting state quieter. The primary task
  is knowing which agents need you and what each is doing.
- Make consequential actions explicit. Never manufacture urgency: the one
  orange in the sidebar means a session is blocked on you.
- Preserve spatial continuity as work changes state. A row never moves because
  its state changed; a new session joins in its natural place.
- Optimize frequently repeated actions for speed and stillness: moving the
  selection with the keyboard, switching tabs, expanding a project.

## Default structures

- **Shell.** Sidebar (`bg-depth`) | detail (`bg-base`), a hairline divider the
  user can drag, a status bar along the bottom. The sidebar header and the tab
  bar share one height (36px) so their hairlines meet.
- **Detail page.** `PageHeader`, then Notices for anything blocking, then facts
  sections ([pages](pages.md)). A session page ends with its transcript.
- **Repeated work.** Rows and tables. Cards only for an independently
  actionable or elevated group, never one per datum.

## Before designing

- What is the user trying to understand, decide or do now?
- Which shipped view or `ui/` component already solves part of it?
- What are the empty, loading, partial, success, failure and disabled states?
- What must stay visible while the user acts?
- What does it cost at 10,000 rows?

## Reject these defaults

These are the generic generated-product look. Never ship them:

- A centered hero over interchangeable cards; oversized welcome copy.
- A card, border, badge, icon or pill for every piece of metadata.
- Decorative gradients, glow, glass, textures, fake depth, ornamental shadows;
  color used only to make a screen feel lively.
- Floating controls with no structural reason; floating or capsule tab bars.
- Mixed icon families (the Octicons rule in [icons](icons.md) is the only
  exception).
- Tiny muted copy used to make density fit.
- Color literals, or per-component dark-mode colors.
- More than one equally prominent primary action.
- Repeated summaries that answer no new question.
- Animation that delays reading or routine interaction.
