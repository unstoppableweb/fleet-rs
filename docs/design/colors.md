# Colors

Back to [DESIGN.md](../../DESIGN.md).

## The layer rule

Views and `ui/` components read **semantic roles** from the theme and nothing
else: `theme.fg_primary`, `theme.bg_subtle`, `theme.line_base`. Never a hex
value, never `rgb(..)` or `hsla(..)` outside the token module. A raw value
stays fixed while the theme around it changes and breaks in at least one
appearance.

Pick a role for its semantic job, never because its current hue looks right.

```rust
// Correct: a tinted fill is the -subtle role, its ink is the -strong role
div().bg(t.bg_success_subtle).text_color(t.fg_success_strong)

// Incorrect: a raw literal, or a solid intent at low opacity
div().bg(rgb(0x30_86_00)).text_color(t.bg_accent.opacity(0.1))
```

The source of truth is `crates/fleet-gui/src/theme/tokens.rs`
(`Tokens::dark()` and `Tokens::light()`). `Theme` (a GPUI global) derefs to
`Tokens`, so a view writes `let theme = *cx.global::<Theme>();` and reads
fields. Components read it themselves.

## What text or icon color do I use?

```
On a solid intent fill (bg_accent, bg_destructive)?
 ├── Yes → fg_emphasis
 └── No
      ├── Titles, emphasis, assistant prose and selected navigation → fg_primary
      ├── User messages, unselected navigation and supporting text → fg_secondary
      ├── Explanation after a state on the same line → fg_tertiary
      ├── A count beside a label, trailing hints → fg_quaternary
      ├── Disabled → fg_disabled
      ├── Small text in a state (badge label, 11px and below)
      │      → fg_{success,warning,destructive,special}_strong (info: fg_info)
      └── Accent ink for an accent action → fg_accent
```

## What background do I use?

```
Is it the one highest-priority action?
 ├── Yes → bg_accent with fg_emphasis
 └── No
      ├── A destructive action that loses something for good → bg_destructive
      ├── A tinted state surface → bg_{info,success,warning,destructive,special}_subtle
      ├── Disabled control → bg_disabled
      ├── Hover over a page or list surface → bg_subtle
      ├── Selected row, neutral badge fill → bg_muted
      ├── A raised surface (settings group, notice) → bg_primary
      ├── The sidebar rail → bg_depth
      └── Page surface → bg_base
```

Borders and dividers use `line_*`. Elevation: fleet draws no shadows yet; a
surface is a hairline plus a fill.

## Token mapping

The starting palette is Canopy's default theme (`:root` and `:root.dark`),
originally adopted in fleet commit `8fedd36` and checked against Canopy commit
`d3c5d4fb1523c4d8ba9b21421e2d5b50e9aafb31` (2026-11-03; Canopy's source is not public):
`packages/ui-shared/src/styles/generated-theme-tokens.css` and
`generated-theme-tokens.web.css`. Values are sRGB; `a` is alpha.
Canopy's `color-mix(.., N%, transparent)` is the color at alpha N.

**Fleet's dark appearance deliberately softens that palette.** The surface
ladder moves up one Canopy rung (depth takes the old base, base takes the old
primary, and so on); the last control rung continues the 8/255 sRGB step to
`#2E2E2E`. Primary ink is `#CECECE`, the rounded sRGB result of Canopy's
80% primary ink over its original `#0B0B0B` page. The ink is opaque, so it
stays consistent across surfaces. These are fleet adaptations, not new
upstream generated values. Disabled fill rises from `#1D1D1C` to `#252524`, preserving its original
7/255 separation above the dialog/menu surface (`bg_secondary`).
Intent colors, borders and the light palette retain
Canopy's values. See [the contrast investigation](#soft-contrast-investigation).

| Rust role (`Tokens`)    | Canopy role            | Dark               | Light              |
| ----------------------- | ---------------------- | ------------------ | ------------------ |
| `bg_depth`              | `bg-depth` (`-sidebar`) | `#0B0B0B`          | `#ECECEB`          |
| `bg_base`               | `bg-base`              | `#101010`          | `#F2F2F1`          |
| `bg_primary`            | `bg-primary` (`-card`) | `#161616`          | `#F7F7F6`          |
| `bg_secondary`          | `bg-secondary`         | `#1E1E1E`          | `#FFFFFF`          |
| `bg_tertiary`           | `bg-tertiary`          | `#262626`          | `#FFFFFF`          |
| `bg_quaternary`         | `bg-quaternary`        | `#2E2E2E`          | `#FFFFFF`          |
| `bg_subtle` (hover)     | `bg-subtle`            | white, a 0.065     | black, a 0.04      |
| `bg_muted` (selected)   | `bg-muted`, `bg-selected` | white, a 0.105  | black, a 0.075     |
| `bg_disabled`           | `bg-disabled`          | `#252524`          | `#ECECEB`          |
| `bg_inverse`            | `bg-inverse`           | `#FFFFFF`          | `#000000`          |
| `fg_primary`            | `fg-primary`           | `#CECECE`          | `#000000`          |
| `fg_secondary`          | `fg-secondary`         | `#B7B7B6`          | `#555554`          |
| `fg_tertiary`           | `fg-tertiary`          | `#8C8C8B`          | `#636362`          |
| `fg_quaternary`         | `fg-quaternary`        | `#636362`          | `#9E9E9D`          |
| `fg_disabled`           | `fg-disabled`          | `#5E5E5D`          | `#8C8C8B`          |
| `fg_emphasis`           | `fg-emphasis`          | `#FFFFFF`          | `#FFFFFF`          |
| `fg_accent`             | `fg-accent`            | `#61BB5F`          | `#058813`          |
| `fg_destructive`        | `fg-destructive`       | `#FF7367`          | `#D80318`          |
| `fg_warning`            | `fg-warning` (`attention`) | `#E28530`      | `#B95900`          |
| `fg_success`            | `fg-success` (`positive`) | `#70BA55`       | `#308600`          |
| `fg_special`            | `fg-special`           | `#AC82FF`          | `#7F33EB`          |
| `fg_info`               | `fg-info` (blue)       | `#679BFF`          | `#0C45EB`          |
| `fg_destructive_strong` | `fg-destructive-strong`| `#FF7367`          | `#C70002`          |
| `fg_warning_strong`     | `fg-warning-strong`    | `#E28530`          | `#A64E00`          |
| `fg_success_strong`     | `fg-success-strong`    | `#70BA55`          | `#217900`          |
| `fg_special_strong`     | `fg-special-strong`    | `#AC82FF`          | `#7224D7`          |
| `line_base`             | `line-base`            | white, a 0.138     | black, a 0.077     |
| `line_secondary`        | `line-secondary`       | white, a 0.128     | black, a 0.069     |
| `line_selected`         | `line-selected`        | `#939392`          | `#5B5B5A`          |
| `line_focus`            | `line-focus`           | `#65BD63`          | `#209424`          |
| `line_accent`           | `line-accent`          | `#61BB5F` a 0.64   | `#058813` a 0.851  |
| `line_destructive`      | `line-destructive`     | `#FF7367` a 0.64   | `#D80318` a 0.731  |
| `line_warning`          | `line-attention`       | `#E28530` a 0.64   | `#B95900` a 0.846  |
| `line_success`          | `line-positive`        | `#70BA55` a 0.64   | `#308600` a 0.863  |
| `bg_accent`             | `bg-accent`            | `#058813`          | `#058813`          |
| `bg_accent_hover`       | `bg-accent-hover`      | `#007A00`          | `#007A00`          |
| `bg_accent_subtle`      | `bg-accent-subtle`     | `#61BB5F` a 0.16   | `#058813` a 0.16   |
| `bg_destructive`        | `bg-destructive`       | `#D80318`          | `#D80318`          |
| `bg_destructive_hover`  | `bg-destructive-hover` | `#C70002`          | `#C70002`          |
| `bg_destructive_subtle` | `bg-destructive-subtle`| `#FF7367` a 0.16   | `#D80318` a 0.16   |
| `bg_success_subtle`     | `bg-success-subtle`    | `#70BA55` a 0.16   | `#308600` a 0.16   |
| `bg_warning_subtle`     | `bg-warning-subtle`    | `#E28530` a 0.16   | `#B95900` a 0.16   |
| `bg_info_subtle`        | `bg-info-subtle`       | `#679BFF` a 0.16   | `#0C45EB` a 0.16   |
| `bg_special_subtle`     | `bg-special-subtle`    | `#AC82FF` a 0.16   | `#7F33EB` a 0.16   |
| `overlay_scrim`         | `overlay-scrim`        | black, a 0.64      | black, a 0.42      |

Canopy roles not mapped yet (solid `bg-success`, `bg-warning`, `bg-info`,
`bg-special`, the `overlay-*` hover ladder, shadows and chart palettes) arrive
with the first component that needs them, via
[When a role is missing](#when-a-role-is-missing).

### Worktree group colors

The six `categorical` token slots map to Canopy's `categorical-1..6` names.
Canopy's reference values were not available in this checkout, so these values
were chosen from fleet's intent inks and related hues. `neutral` uses
`fg_tertiary`; both it and an unknown newer value render as quiet gray.

| Token | Hue source | Dark | Light |
| --- | --- | --- | --- |
| `categorical-1` | blue (`info`) | `#679BFF` | `#0C45EB` |
| `categorical-2` | purple (`special`) | `#AC82FF` | `#7F33EB` |
| `categorical-3` | pink | `#F0729F` | `#C5286A` |
| `categorical-4` | orange (`warning`) | `#E28530` | `#B95900` |
| `categorical-5` | green (`success`) | `#70BA55` | `#308600` |
| `categorical-6` | teal | `#3FB8B0` | `#00807A` |

Canopy's accent is green. It is not a brand color to sprinkle: the accent
belongs to the one primary action, the selected-tab underline and the keyboard
focus ring. Everything else is neutral.

## Soft contrast investigation

The 2026-11-06 Canopy/fleet comparison is not evidence of stale generated
colors. At the source commit above:

- `generated-theme-tokens.css:445–471` still defines dark `bg-base` as
  `#0B0B0B` and `fg-primary` as `#FFFFFF`; the web export agrees.
- `scripts/brand/color-engine/upstream/generatedTheme.ts:2647–2669` pins
  primary lightness to 0 (light) or 1 (dark). Its contrast setting changes
  secondary hierarchy and surface spacing, not primary ink.
  The demo agrees (`theme-token-reference/color-engine-demo.html:835–842`,
  `color-engine-demo.generated.js:12`).
  `brands/canopy/brand.json:17–35` uses contrast 1 and dark seed `#0B0B0F`.
  The desktop's runtime brand stylesheet (`apps/desktop-app/src/renderer/src/lib/theme.ts:70–93`)
  uses that same recipe.
- `packages/ui-shared/src/components/markdown-render.tsx:326–327` uses primary
  for assistant body, headings, strong and inline code, and primary at 80%
  for preformatted code. Desktop `apps/desktop-app/src/renderer/src/styles/globals.css:100–110` also pins prose to
  primary. Fleet therefore keeps assistant prose primary; claiming upstream
  body text is secondary would be incorrect.
- Canopy does use secondary for user bubbles (`chat/MessageEditEntry.tsx:224–225`),
  unselected chat rows (`StandaloneChatRow.tsx:74–79`), sidebar worktree labels
  (`WorktreeRow.tsx:4216`) and tool rows (`chat/StepRow.tsx:71`). Fleet now
  uses secondary for user bubbles and unselected list rows, retaining primary
  for the selection and tertiary for ended sessions. The user bubble's
  “Show more lines” action also uses secondary: tertiary on the raised bubble
  would be 4.496:1, just below AA (previously 4.95:1); secondary gives 7.54:1.
- `canopy-tokens-core.css:742–743` requests antialiased/grayscale font smoothing;
  weights are 400/450/500 (`:91–94`), with headings 450 (`:894–895`). Fleet
  already uses 400/450. Browser and GPUI rasterization, screenshot scaling and
  the installed Canopy appearance can affect perceived weight. Source alone
  cannot identify their contribution. The supplied image contains white pixels
  in both transcripts, but its dominant transcript surface is RGB 17 in Canopy
  versus RGB 7 in fleet (screen pixels, not inferred CSS token values).

The owner wants the calmer rendered result, so fleet calibrates dark ink and
surfaces centrally in `Tokens`, while fixing the demonstrated role mismatches.
There are no component-local dark/light pairs, opacity overrides, font changes
or new redraw work.

Light mode's generated palette also matches. The supported improvements are
user-bubble and navigation role corrections in both appearances. Retain the
existing light surfaces and black heading ink: there is no light screenshot
showing a need to recalibrate them. A softer light primary could be evaluated
with a matching owner capture, rather than inferred from the dark comparison.

### Contrast checks

WCAG relative luminance in sRGB (rounded to two decimals). Translucent
selection fills are composited over the rail before measuring.

| Text / surface | Before (ink / surface) | Ratio | After (ink / surface) | Ratio |
| --- | --- | ---: | --- | ---: |
| Assistant / page | `#FFFFFF` / `#0B0B0B` | 19.68:1 | `#CECECE` / `#101010` | 12.09:1 |
| Code / card | `#FFFFFF` / `#101010` | 19.03:1 | `#CECECE` / `#161616` | 11.49:1 |
| Secondary / page | `#B7B7B6` / `#0B0B0B` | 9.81:1 | `#B7B7B6` / `#101010` | 9.48:1 |
| User bubble / surface | `#FFFFFF` / `#1E1E1E` | 16.67:1 | `#B7B7B6` / `#262626` | 7.54:1 |
| Unselected sidebar / rail | `#FFFFFF` / `#060606` | 20.26:1 | `#B7B7B6` / `#0B0B0B` | 9.81:1 |
| Selected sidebar / composite | `#FFFFFF` / `#202020` | 16.29:1 | `#CECECE` / `#252525` | 9.74:1 |
| Primary / raised control | `#FFFFFF` / `#262626` | 15.13:1 | `#CECECE` / `#2E2E2E` | 8.63:1 |
| Tertiary / page | `#8C8C8B` / `#0B0B0B` | 5.85:1 | `#8C8C8B` / `#101010` | 5.65:1 |
| Light primary / page | `#000000` / `#F2F2F1` | 18.75:1 | `#000000` / `#F2F2F1` | 18.75:1 |
| Light user bubble / white | `#000000` / `#FFFFFF` | 21.00:1 | `#555554` / `#FFFFFF` | 7.46:1 |
| Light unselected sidebar / rail | `#000000` / `#ECECEB` | 17.76:1 | `#555554` / `#ECECEB` | 6.31:1 |
| Light selected sidebar / composite | `#000000` / `#DADAD9` | 15.01:1 | `#000000` / `#DADAD9` | 15.01:1 |

Primary and secondary body ink meet AA (4.5:1) across page, card, popover,
control and sidebar surfaces, including selected rows. Primary stays above
secondary, which stays above tertiary. Quaternary and disabled ink are hints
and disabled controls, not body text. Tests pin the hierarchy, AA floor and
a dark primary/page contrast ceiling of 16:1 to prevent harsh white returning.

## State colors

Intent hues are fixed in every appearance (info is blue, special is purple), so
meaning survives an accent change. Never use the accent for a state.

| Session state       | `StatusGlyph`      | Ink                     |
| ------------------- | ------------------ | ----------------------- |
| Starting            | `Queued` (dashed)  | `fg_tertiary`           |
| Idle                | `Idle` (6px dot)   | `fg_quaternary`         |
| Idle, agent has background work | `Waiting` (purple dot) | `fg_special` |
| Running             | `Running` (green dot) | `fg_success_strong`  |
| Awaiting approval   | `NeedsYou` (?)     | `fg_warning`            |
| Parked              | `Paused`           | `fg_secondary`          |
| Stopped             | `Cancelled` (stop) | `fg_tertiary`           |
| Failed              | `Failed` (x)       | `fg_destructive_strong` |
| Idle, last turn stopped early | `IdleFailed` (6px dot) | `fg_destructive_strong` |

The sidebar's `Idle Agents` row uses the `Idle` dot, `fg_quaternary`, and swaps
it for `IdleFailed`, the same still dot in `fg_destructive_strong` (dark
`red_300`, light `red_600`, as `Failed`), when a failed session is anywhere inside
the group. It never carries the state alone: the tooltip reads `Includes N
failed`.

Running takes the success hue, not the accent (the accent never marks a
state) and not info blue (that is `Ready`, also a dot). It is the only
saturated dot in a list of quiet ones, so a screen of running sessions reads
at a glance against the grey `Idle` dots, in dark (`#70BA55`) and light
(`#217900`). `Done` shares the hue but is a check, not a dot.

Worktree markers: dirty working tree is the `DiffModified` Octicon in
`fg_warning`; ahead and behind are quiet `fg_tertiary` text with an arrow icon.
The diff stat is `+x` in `fg_success_strong` and `−y` in
`fg_destructive_strong`, always with its sign; the worktree page's larger
figures use `fg_success` and `fg_destructive`.
A pull request's glyph takes its state's ink: `fg_success_strong` (open),
`fg_secondary` (draft), `fg_warning_strong` (in the merge queue),
`fg_special_strong` (merged) and `fg_destructive_strong` (closed). **Open is
green on purpose, by the owner's decision.** Canopy's row draws an open PR in
gray (`fg-secondary`, "not green") while its header badge draws it green;
fleet's row follows the header. Checks have no ink in the row: passing, failing
and running appear in the tooltip only. Each state also has its own glyph and
the tooltip names it, so colour is never the only cue.

Pair color with text, icon, shape or position: color alone never carries a state.

## Never

- Raw color values in views or components. `rgb()` and `rgba()` live in
  `theme/tokens.rs` and nowhere else.
- Component-local light and dark color pairs: `if theme.dark { .. } else { .. }`
  in a view means a role is missing.
- Fading a solid intent for a tint (`bg_accent.opacity(0.1)`). A tinted surface
  takes the intent's `-subtle` role.
- Inventing role names. If a field is not on `Tokens`, it does not exist.

## When a role is missing

1. Confirm no existing role expresses the meaning.
2. Confirm the need recurs; a one-view preference is not enough.
3. Take the value from Canopy's tokens, add the narrowest field to `Tokens` with
   both appearances, and add its row to the table above.
4. Check contrast and hierarchy in both appearances with the headless screenshots (see [process](process.md#screenshots)).
