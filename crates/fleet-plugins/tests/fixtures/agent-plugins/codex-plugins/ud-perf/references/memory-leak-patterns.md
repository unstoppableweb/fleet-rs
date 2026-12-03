# Memory Leak Patterns Reference

Small examples of the patterns, with a fix for each.

## Pattern 1: Timer Without Cleanup

### Before (leaked)

```ts
start(() => tick(), 1000);
```

### After (fixed)

```ts
const id = start(() => tick(), 1000);
onStop(() => stop(id));
```

## Pattern 2: A Cache That Only Grows

### Before

```ts
cache.set(key, value);
```

### After

```ts
if (cache.size > LIMIT) cache.clear();
cache.set(key, value);
```
