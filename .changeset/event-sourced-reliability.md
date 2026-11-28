---
"event-sourced-collection": minor
---

Harden event-sourced mutations and synchronization, and add framework-neutral lifecycle helpers.

- Commit each domain transaction's outbox writes atomically, journal folds, and recover prepared events against materialized state before pushing.
- Give folded payloads fresh event ids and preserve row order across retryable failures.
- Maintain per-row server-sequence watermarks so concurrent edits converge and local echoes are not blindly skipped.
- Make backend resets atomic and rebuild local materialized state; exclude local-only collections from reset uploads.
- Discard superseded dead letters, make conflict row-version rollback conditional, and preserve retry budgets across network outages.
- Forward all shared options through browser, Node, and React Native helpers; separate internal collection schema versions.
- Add durable sync preferences, `subscribeSyncEnabled`, `db.startAutoSync`, cancellation, and `maxPullPages`.
- Add `defineCollections`, default `BasicIndex` support, cached sync-status counters, and internal hot-query indexes.
- Add `/testing`, `/worker`, `/presets`, `/utils`, `/locks`, and `/react/settings` entry points plus generic React bindings.
