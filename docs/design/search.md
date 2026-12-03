# Search and page filters

Back to [DESIGN.md](../../DESIGN.md). Source: Canopy's
`references/canopy/docs/design/search.md`.

## Page filters

A page filter is a quiet capsule dropdown. It shows what it keeps, ends with a
chevron, and has no fill until hovered or open. Use the shared `Dropdown` with
`DropdownStyle::Chip`; keep tabs in the header and put choices in the menu,
never buttons inside a field. Keep up to three filters inline. If a page needs
more, group them behind one Filter dropdown.

When a filter hides every row, keep the filter visible and show an `EmptyState`
in the list: a glyph, one sentence, and one action named for what it clears.

The Interrupted Sessions page is the first user. Its dropdown says **Any
cause**, **Usage limit**, or **Restart**; **Resume all** acts on the rows that
the current cause keeps.

## Search

Fleet has not built page search yet. When it does, follow Canopy's page search
row: the search field owns its query, result count and Clear action, with quiet
filter dropdowns beside it. Search never replaces tabs or puts buttons inside
the field. Follow Canopy's field sizing and spacing when adding the first
searchable page.
