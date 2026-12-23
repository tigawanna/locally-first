# Changelog

All notable changes to `event-sourced-sqlite` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.1.0] - 2026-12-23

First release, experimental. The API and the stored tables can change in any 0.x release.

### Added

- `openEventSourcedSqlite`: an engine that stores each row and its event in one SQLite transaction, and syncs with the push/pull protocol of `event-sourced-collection`.
- `sqliteCollectionOptions` and `createEngineMutationFn`: use the engine through TanStack DB collections and live queries. `where`, `orderBy` and `limit` run as SQL.
- `watchQuery`: run an SQL query again when its collections change.
- `openBrowserDriver` for the browser's private file system, and `createQueuedDriver` for other SQLite libraries such as expo-sqlite and better-sqlite3.
