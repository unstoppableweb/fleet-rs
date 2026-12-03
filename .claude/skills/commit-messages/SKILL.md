---
name: commit-messages
description: >-
  How to write commit messages in this repository. Use when you create a
  commit or write a squash-merge message.
---

# Commit messages

A commit message has a subject line, a blank line, and a body.

## Subject

- At most 83 characters.
- Say what the change does, not which files it touches.
- An optional type prefix is fine: `fix:`, `feat:`, `docs:`, `test:`, `ci:`,
  `refactor:`, `perf:`.

## Body

- Say why the change is needed and what it changes in behavior.
- Name anything a reviewer must check, and anything you did not do.
- Wrap lines at about 80 characters.
- Leave the body out only for a trivial change.

## Do not

- Add `Co-Authored-By` or other attribution lines.
- Put secrets, tokens or local paths in the message.
- Commit when there is nothing to commit. Say so instead.

## Example

```
fix: Stop the poller after the last subscriber leaves

The poller kept a GitHub lane busy for a closed window. It now stops
when its subscriber count reaches zero and starts again on the next
subscribe.
```
