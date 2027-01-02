# Changelog

All notable changes to `event-sourced-kotlin` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- `openEventLog`: records every write to your SQLite tables with triggers and syncs them. The protocol and the stored tables are those of `event-sourced-sqlite`.
- `event-sourced-kotlin-room`: the same for a Room 3 database, with `openWithEventLog`. Flows notice synced rows.
- `startAutoSync` and `syncIfDue`: sync at fixed moments that are the same on every device.
