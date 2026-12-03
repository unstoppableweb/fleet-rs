---
name: react-memory-patterns
description: Demo guidance on timers and effects in UI components. Applies when writing or reviewing components that use timers or polling.
---

# Demo Memory Rules

Apply these rules when you write or review a component in the sample code.

## Rules

### 1. Stop every timer you start

```ts
const id = start(tick, 1000);
onStop(() => stop(id));
```

### 2. Keep caches bounded

Clear or trim a cache before it passes its limit.

### 3. Pause polling when the view is hidden

Poll only while the view is visible.

## When to Apply

- A component starts a timer or a poll.
- A component keeps a cache.

Refer to [memory-leak-patterns.md](../../references/memory-leak-patterns.md) for more examples.
