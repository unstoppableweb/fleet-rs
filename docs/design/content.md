# Content and naming

Back to [DESIGN.md](../../DESIGN.md). Canopy's full copy rules are in
`references/canopy/docs/ux-writing.md`; this is the part fleet uses.

Voice: precise, calm, direct, technically literate, evidence-led, restrained.
Confidence comes from clarity and accurate state, never hype, novelty or false
certainty. Fleet's users are engineers, so exact technical terms (worktree,
branch, harness, ACP) stay; protocol and transport names do not.

- Start with the user's job; put the answer, state or action first.
- Concrete nouns, active verbs. Cut ceremony, praise, repeated summaries, and
  narration about how the UI was built.
- Every section, notice and explanation answers a new question.
- Use the daemon's words for domain things (project, worktree, session,
  harness, awaiting approval) and use them the same way everywhere. Define an
  unfamiliar term once.
- Never surface internal state names, wire enums or slice numbers: say
  `Awaiting approval`, not `AwaitingApproval { .. }`, and never `slice 7.3`.
- Sentence case everywhere: headings, controls, tabs, facts, badges. Never
  uppercase labels or title-case them.
- Label actions specifically: `New session`, not `Add` or `OK`.
- No em dashes in interface copy. Use a colon, a comma or a new sentence.
- Notices put the state first, then the recovery action or the reason; prose,
  not bullets, unless the items truly are a list.
- Third-party text (a session title the harness chose, a branch name) is shown
  as given, on one line, truncated; never rewritten.
- Empty states say why the state exists and what the user can do next.
- Numbers: group thousands (`10,119`); counts in a sentence use the digit and
  the noun (`3 ahead`); an age is relative (`3s ago`) with the absolute UTC
  time beside it only where it answers "when exactly".
- Status words the user sees are the `GlyphState` names (`Running`, `Needs you`,
  `Failed`) or the daemon's own state label in sentence case.

```
// Correct
Session failed  harness exited unexpectedly

// Incorrect: internal, vague, no recovery path
Error: SessionState::Failed(Reason(ExitUnexpected))
```

## Unrecorded and removed facts

- A fact the daemon never recorded (history from before the field existed)
  reads `Unknown`. Show `Unknown`, not a guess or an empty value.
- A reference to something since removed reads `<thing> no longer exists`, in
  quiet text and not a link. A session is never removed (closing hides it), so
  a session the app has no row for reads `Closed or not loaded` and stays a
  link that reopens it.
- A fact a client reported about itself, which the daemon cannot check, says
  so: `CLI (as the client reported)`.

## Placeholders

A placeholder is honest about what it is and never names a roadmap:

- `No transcript yet. The conversation for this session will appear here.`
- `Nothing selected. Select a project, worktree or session in the sidebar.`
- `Git status not observed yet`
