# Changelog

All notable changes to `event-sourced-sqlite` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

A new design. The app owns its tables, migrations, indexes and queries. The package only keeps the event log. Files written by 0.1 are refused with `OldDatabaseError`; the README says how to move.

### Added

- `openEventLog`: records every write to your tables with triggers, whoever makes it, and syncs them.
- `migrate`: runs your migrations with the triggers out of the way, once per version.
- `expoSqlite`, `opSqlite` and `betterSqlite3`, which take the database you already opened.
- `event-sourced-sqlite/drizzle`: `syncedTables` describes your Drizzle schema to the event log, and `drizzleMigrations` runs the migrations drizzle-kit generated.
- A sync lock in the database, so an app and a background task can share a file.
- `startAutoSync`: syncs at fixed moments that are the same on every device, so an idle server wakes up once for all of them.
- `syncIfDue`: the same for background tasks, which the system starts whenever it likes. A device that missed a whole slot syncs outside the window too. `currentSlot` and `nextSlot` give the moments themselves.
- `heldBackEvents`: pulled rows that a constraint refused, with the reason. The rest is applied.
- `announceWrites`: tells subscribers what changed outside the event log.

### Changed

- TanStack DB is optional and moved to `event-sourced-sqlite/tanstack`. `sqliteCollectionOptions` is now `syncedCollectionOptions`, and `createEngineMutationFn` is `createSyncedMutationFn`.
- A TanStack query that SQLite cannot run fails with `UnsupportedQueryError`. Set `allowJavaScriptFilters` for the old behaviour.
- `openBrowserDriver` is now `openBrowserDatabase`, and `createQueuedDriver` is `createQueuedDatabase`.
- `backendMismatch: "resetCursor"` keeps every row and uploads those the new server does not have.

### Removed

- `openEventSourcedSqlite`, its `insert`, `update`, `delete` and `query`, the `es_rows_*` tables, and `watchQuery`.

### Fixed

- A sync could freeze the app until it ended when the server answered quickly. It now gives the app a turn between transactions.
- A sync could go on for as long as the app kept writing. It now sends what was there when it started, and later edits wait for the next one.
- `sync()` called while another sync ran returned that one, which could miss the newest edits. It now waits for one more. With `waitMs: 0` it still joins the running one.
- Ids no longer depend on `crypto`, which React Native does not have. The randomness comes from SQLite.
- With op-sqlite on Android, closing the event log could crash the app moments later, because of a bug in op-sqlite. See Known limits in the README.
- An edit through TanStack DB could hang forever when it moved the window of a query with a limit.

## [0.1.0] - 2026-12-23

First release, experimental. The API and the stored tables can change in any 0.x release.

### Added

- `openEventSourcedSqlite`: an engine that stores each row and its event in one SQLite transaction, and syncs with the push/pull protocol of `event-sourced-collection`.
- `sqliteCollectionOptions` and `createEngineMutationFn`: use the engine through TanStack DB collections and live queries. `where`, `orderBy` and `limit` run as SQL.
- `watchQuery`: run an SQL query again when its collections change.
- `openBrowserDriver` for the browser's private file system, and `createQueuedDriver` for other SQLite libraries such as expo-sqlite and better-sqlite3.
