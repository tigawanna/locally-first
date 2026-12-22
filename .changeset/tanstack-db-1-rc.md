---
"event-sourced-collection": minor
---

Support TanStack DB 1.0 (tested against `1.0.0-rc.1.10`).

- **Breaking:** peer dependencies on `@tanstack/db` and the `*-db-sqlite-persistence` packages now require `>=1.0.0-rc.0`. TanStack DB 0.x is no longer supported.
- Wait on transactions with `tx.when("settled")` in place of the removed `tx.isPersisted.promise`. Docs and examples are updated to match.
- Collection mutation hooks now return `Promise<void>`, as TanStack DB 1.0 requires.
