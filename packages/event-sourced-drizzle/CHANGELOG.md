# Changelog

All notable changes to `event-sourced-drizzle` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.1.0] - 2026-12-23

First release on npm. If you used 0.0.1 from the repository:

**Migration needed.** The tables from `defineOutboxTable`, `defineInboxTable` and, on Postgres, `defineDeadLetterTable` have changed. Run `drizzle-kit generate` and apply the migration before you start the engine.

### Added

- `DrizzleAdapter.queryRowOutbox` (optional). The included SQLite and Postgres adapters have it. Add it to your own adapter so that an older change from another device cannot undo an edit that was already pushed.

### Fixed

- The build now includes the `/sqlite`, `/pg` and `/react` entry points. Before, only the main entry was built.
- The shipped table definitions work with the engine. On SQLite nothing was ever sent, because the outbox had no `next_attempt_at` column. On Postgres every local write failed with `out of range for type integer`, because `local_seq` was an `integer`. The outbox and inbox also lacked other columns the engine writes, such as `tx_id`, `client_id`, `schema_version` and `base_version`. Events stuck in a SQLite outbox are sent on the first sync after the upgrade.
- An older change from another device no longer undoes a newer local edit. The device that made the edit kept showing the old value while every other device showed the new one. Fields that the edit did not set still get the older change.
- With `conflictDetection`, an edit the server rejects for any reason, such as failed validation, no longer blocks the row. Before, later edits of that row were refused as a `CONFLICT`, including edits that were already queued.
- `createSqliteEventLogBackend` accepts an event it already has. Before, it answered `CONFLICT` when a device sent an update again because the answer to its first push was lost.

### Changed

- `createSqliteEventLogBackend` is exported from `event-sourced-drizzle/testing`, not from the main entry. It needs `better-sqlite3`, and the main entry pulled a copy of that Node-only driver into every app.
- With `conflictDetection`, transactions that edit the same row are pushed in separate requests, because a rejected edit changes the `baseVersion` of the next one.
