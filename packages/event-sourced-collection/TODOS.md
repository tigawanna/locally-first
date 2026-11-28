# Todos

Next work in `event-sourced-collection`, in order. Background is in
`ARCHITECTURE.md` under Open issues.

## 1. Prune row watermarks safely

**Status:** Not implemented

`rowversions` is always maintained for convergence, so it grows by touched synced key
whether or not `conflictDetection` is enabled. `pruneSyncedEvents()` does not trim it.

**Implement:** define retention that cannot allow an older replayed event to overwrite
newer row state. A simple age-based cutoff is not sufficient.

## Completed recently

- Same-row concurrent edits converge through always-on row watermarks.
- Prepared outbox writes and hidden `outboxjournal` recovery close the outbox/state
  crash window.
- Backend mismatch `resetCursor` performs an authoritative local replica rebuild.
- `sync()` / `manualSync()` accept `{ signal }`; `maxPullPages` defaults to 1000 and
  `PullPageLimitError` is exported.
- `setSyncEnabled()` is async/durable, with `subscribeSyncEnabled`,
  `useDbSyncEnabled`, `useDbManualSync`, and `db.startAutoSync()`.
- Network/transport outages no longer consume retry attempts; only server responses do.
- Platform helpers use `modules` and forward `sendPrevious` / `compactOnWrite`.
- `defineCollections`, focused subpath exports, and the packaged worker transport are
  available.
