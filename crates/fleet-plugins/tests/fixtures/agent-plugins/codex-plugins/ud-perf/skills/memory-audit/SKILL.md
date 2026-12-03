---
name: memory-audit
description: >-
  $ud-perf:memory-audit only. Scan the sample code for leaked timers and slow
  loops, and report what you find.
---
# Memory Audit Command

Use it only through explicit `$ud-perf:memory-audit` invocation. Codex will not invoke it implicitly.

# Memory Audit Command

Scan the sample code for leaked timers and slow loops, and report what you find.

## Usage

```
$ud-perf:memory-audit [path]
```

**Scan the default folder:**
```
$ud-perf:memory-audit
```

**Scan one folder:**
```
$ud-perf:memory-audit src/widgets
```

## What It Does

1. Reads the files under the path.
2. Applies the rules of the `react-memory-patterns` skill.
3. Writes a report with one section per finding.

## Categories Scanned

| Category | Severity |
|----------|----------|
| Timers without cleanup | HIGH |
| Values copied into closures | MEDIUM |
| Caches that only grow | LOW |

## Workflow

Use the `memory-auditor` agent for the scan, then summarize its report.
