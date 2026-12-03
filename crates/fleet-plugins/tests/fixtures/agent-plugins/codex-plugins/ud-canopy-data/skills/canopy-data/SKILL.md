---
name: canopy-data
description: >-
  Answer questions about the sample bookstore database. Use for customers, books, orders and revenue.
  Supplies what the schema does not say: which table answers which question, which filters are mandatory,
  and which results are wrong without an error.
user-invocable: false
---

# Bookstore data

The sample database has three tables: `books`, `customers` and `orders`.

Read these files before you write a query:

- `references/routing.md` — which table answers which question
- `references/definitions.md` — what "customer" and "revenue" mean as filters
- `references/traps.md` — queries that give wrong answers
- `references/recipes.md` — complete queries for common questions

## Hard rules

1. Always apply the customer filter in `definitions.md`.
2. Never count cancelled orders as revenue.

## Workflow

### 1 — Route

Match the question against `references/routing.md`.

### 2 — Build

Use `references/recipes.md` when a recipe fits. `recipes.md` has the full query.
