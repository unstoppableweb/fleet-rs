# Typography

Back to [DESIGN.md](../../DESIGN.md).

Inter for UI. JetBrains Mono for code, commands, paths, ids, branches, model
names and compact technical identifiers.

The fonts are vendored in `crates/fleet-gui/assets/fonts/` (SIL OFL, licenses
beside them) and registered at startup by `assets::load_fonts` through
`cx.text_system().add_fonts`. See `assets/SOURCES.txt` for versions and hashes.

## Scale

Defined in `crates/fleet-gui/src/theme/typography.rs`. Set it with the
`TextStyle` methods, never with raw `text_size` or `line_height`.

| Method       | Size / line | Use                                              |
| ------------ | ----------- | ------------------------------------------------ |
| `type_title` | 20 / 28     | The page title, only inside `PageHeader`         |
| `type_m`     | 16 / 24     | Larger body and section text                     |
| `type_s`     | 14 / 20     | Default body, section headings, `Button` labels  |
| `type_xs`    | 13 / 18     | Dense rows, toolbars, facts, tabs, the status bar |
| `type_2xs`   | 11 / 12     | `Badge` labels, trailing row labels              |
| `type_3xs`   | 10 / 14     | `Count` on an icon                               |

The window's root text is `type_xs` in Inter, so most views set nothing.
GPUI's own `text_xs`, `text_sm` and friends use a different scale; do not use
them (they are why ours are named `type_*`).

Weights: normal is 400, `medium()` is 450. Use these two only. Canopy maps
`semibold` and `bold` to 450 and 500; fleet has no use for them.

## Rules

- Typography is system-owned. A view picks an existing text style and never
  tunes size, weight, line height or letter spacing locally. If the system
  cannot express a recurring need, extend the system.
- Never change weight on hover or selection; it shifts layout.
- Sentence case for headings, controls, navigation and labels. Never uppercase
  labels with added letter spacing.
- Carry hierarchy inside a line with ink and weight, not size: the state in
  `fg_primary` at 450, the explanation after it in `fg_tertiary` at 400, same
  size (`Notice` does exactly this).
- Rewrite or reflow before shrinking important text.
- Monospace (`.mono()`) is for identifiers only: a branch, a commit, a path,
  an id, a model name. Never whole sentences or whole tables; in a facts
  section only the identifier's value is mono. Dates people read stay in Inter.
- Names truncate with an ellipsis; identifiers, numbers and times keep their
  full width when space runs out.

```rust
// Correct: same size, hierarchy by ink and weight
div().type_xs().medium().text_color(t.fg_primary).child("Paused")
div().type_xs().text_color(t.fg_tertiary).child("Waiting for approval")

// Incorrect: a smaller size used as hierarchy, and a raw size
div().text_size(px(11.)).text_color(t.fg_secondary).child("Waiting for approval")
```

## Figures

```
Does the number change in place (counter, uptime), or sit stacked in a
column with other numbers?
 ├── Yes → .tabular()
 └── No (counts, sizes, ids, ages inside a row or a sentence)
      → proportional figures (the default)
```

The status bar's totals are tabular; a count beside a sidebar label is not.

## Fonts and weights in GPUI

GPUI selects one face per `(family, weight)` from the registered fonts and does
not apply variable-font axes. Fleet therefore registers static faces: Inter
Regular (400) and Medium (450), cut from Inter 4.1's variable font, and
JetBrains Mono Regular. Adding a weight means adding a face (see
`assets/fonts/make-instances.py`), not a variable axis.
