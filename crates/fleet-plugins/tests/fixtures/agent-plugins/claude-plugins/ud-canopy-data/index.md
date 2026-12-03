# ud-canopy-data

Answer questions about a sample bookstore database correctly.

**Version:** 1.0.0

**Author:** Example Author

## Overview

The sample database has books, customers and orders. This plugin tells the agent which table answers which
question, what each metric means, and which queries give wrong answers without an error.

## Skills

### Bookstore Data

The [Bookstore Data](skills/canopy-data/SKILL.md) skill routes each question to the right table and applies
the mandatory filters.

It has four references:

- [Routing](skills/canopy-data/references/routing.md) — which table answers which question.
- [Definitions](skills/canopy-data/references/definitions.md) — what "customer" and "revenue" mean.
- [Traps](skills/canopy-data/references/traps.md) — queries that give wrong answers.
- [Recipes](skills/canopy-data/references/recipes.md) — complete queries for common questions.

## Design

The skill is not invocable by name. The agent loads it when a question is about the bookstore data.
