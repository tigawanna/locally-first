# Changelog

All notable changes to `event-sourced-collection` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-23

### Added

- `eventHistory: "onDemand"` keeps finished events and row watermarks on disk instead of reading them all at startup. With 10,000 pushed rows, opening on Node went from 491 to 100 ms. In the browser it went from 711 to 334 ms, but single inserts take longer to reach the disk there (40 to 143 ms). The default stays `"all"`.
- `loading: "onDemand"` on a collection reads only the rows your queries ask for. Use it with an indexed `where`; `limit` alone still reads every row. With both options, opening took 33 ms on Node and 152 ms in the browser. See `docs/usage.md` for web and React Native examples.
- `RowAlreadyExistsError`: an insert into an on-demand collection is rejected when the key is already stored but not in memory. Without this, the insert would overwrite the stored row.
- New exported type `CollectionLoading`.
- `PushResponse.backendId` (optional). Return it when one URL can reach more than one server, so events accepted by the wrong server stay queued for the right one.

### Changed

- **Breaking:** `backendMismatch` now defaults to `"fail"` instead of `"resetCursor"`. When a device reaches a server with a different `backendId`, it stops with `BackendMismatchError` and keeps its data and queued changes, instead of rebuilding from the new server and dropping rows that only the old one had. Set `backendMismatch: "resetCursor"` to keep the old behavior, for example if you wipe your development server often. See `docs/usage.md`.
- **Breaking:** under `"fail"`, a server that stops sending `backendId` after a device has seen one counts as a mismatch. Return it on every pull page. `BackendMismatchError.received` and the `onBackendMismatch` hook's `received` can now be `null` for this case.
- Under `"fail"`, a sync with something to push makes one small extra pull first, to check the server.
- Local writes, pushes and pulls are stored in groups instead of row by row. In the browser with 10,000 rows, pushing 100 new events takes 1.6 s (before, none were sent within 30 s), pulling 100 takes 0.6 s, and adding 100 rows in one call went from 1.4 s to 0.1 s right after opening and 0.6 s after earlier writes. Importing 10,000 rows went from 98 s to 11 s, or 5 s with 100 rows per call.
- A push records its attempt once per batch, just before that batch is sent. Batches that are never sent, because an earlier one failed, no longer use up an attempt.
- The internal `outbox` and `inbox` collections have fewer indexes. Your own queries that filter or sort them by `collectionId`, `timestamp`, `nextAttemptAt`, `localSeq` or `globalSeq` still work, but scan the rows.

### Fixed

- Editing a row while an earlier edit of it is being pushed no longer undoes the new edit. The older edit came back from the server and replaced the newer one on screen, and the next edit then made that loss permanent. The same happened when the answer to a push was lost. `RowVersionEntry` has a new optional field, `appliedGlobalSeq`, to prevent this; existing databases need no migration.
- Inserting several rows in one call, then deleting one, adding it again and editing it, no longer drops the other rows' inserts from the outbox. They stayed on the device but were never sent.
- Removing an optional field from a row now removes it on other devices too. Before, they kept the old value.
- A crash while queued edits are being merged no longer restores both the merged edit and its parts, and no longer drops half of an edit that covers several rows.
- With `conflictDetection`, a device no longer gets a `CONFLICT` for its own edits after `compact()`, after a crash during a merge, or when the connection dropped right after the server accepted a push.
- With `conflictDetection`, an edit the server rejects for any reason, such as failed validation, no longer blocks the row. Before, every later edit of that row was refused as a `CONFLICT`. The same happened after `retryDeadLetter()` succeeded, and when the app was closed during `compact()`. An edit made while the rejected one was being sent, or already queued behind it, is now accepted too.
- `compact()` no longer drops a delete that the server still needs. This happened when the row came from another device, when its sent events had been removed with `pruneSyncedEvents()`, and when its insert was sent but the answer never arrived. The row disappeared on this device but stayed on the server and on every other device. Released versions, including 0.1.0, have this bug.
- `backendMismatch: "fail"` no longer loses changes. The server was only checked after the push, so queued changes were sent to the wrong server and marked synced, and the right server never got them. The server is now checked before anything is sent, on every pulled page, and before `retryDeadLetter()` pushes.
- Opening a browser database right after reloading the page during a large write no longer fails with `sqlite3_open_v2`. The previous page can hold the file for a moment, so the open now retries for up to 5 seconds.
- The first open after many writes no longer slows down with the square of their number. Startup recovery now marks (or discards) all prepared outbox rows in one call instead of one call per row. With 10,000 new rows on Node, opening went from 52 s to 1.4 s.

## [0.1.0] - 2026-12-22

This release moves the package to TanStack DB 1.0. It was tested against
`1.0.0-rc.1.10`.

**Upgrading from 0.0.17, in short:**

- Upgrade `@tanstack/db`, `@tanstack/react-db` and your `*-db-sqlite-persistence` package to `1.0.0-rc` or later. TanStack DB 0.x is no longer supported.
- Replace `tx.isPersisted.promise` with `tx.when("settled")` in your own code. TanStack DB 1.0 removed `isPersisted`.

### Changed

- **Breaking:** the peer ranges for `@tanstack/db` and every `@tanstack/*-db-sqlite-persistence` package are now `>=1.0.0-rc.0`. The old `>=0.6.0` range did not match TanStack prereleases.
- The engine waits on transactions with `tx.when("settled")` instead of `tx.isPersisted.promise`. Both resolve with the transaction and reject with the original error.
- Collection `onInsert`/`onUpdate`/`onDelete` hooks return `Promise<void>`, as TanStack DB 1.0 requires.
- README and `docs/SETUP.md` examples use `when("settled")`.

## [0.0.17] - 2026-12-12

This release changes how mutations become durable, how replicas converge, and who
owns background sync and the sync preference. Ordinary collection reads/writes are
unchanged, but server authors, apps with custom settings/polling layers, and apps
reading internal collections should review the migration notes below.

**Upgrading from 0.0.16, in short:**

- `setSyncEnabled()` is now async and the engine stores the preference itself. Drop any mirrored `syncEnabled` field in your own settings rows.
- Replace hand-rolled sync polling with `db.startAutoSync()`. Pass `align` for fixed UTC sync slots.
- Platform helpers take `modules` instead of `load`.
- Servers with `conflictDetection` enabled should reject stale `baseVersion` writes with `CONFLICT`.

### Added

- `defineCollections()` (from `/utils`) for one typed collection registry shared by `AppDb` and the runtime factory.
- `db.startAutoSync(options?)` with pending/reconnect/foreground scheduling, optional polling, coalescing, connectivity checks, retry delay, and cancellation. It replaces the common React Query polling wrapper.
- `startAutoSync({ align: { everyMs, offsetMs?, jitterMs? } })` syncs on fixed UTC wall-clock slots (multiples of `everyMs` since the epoch; `15 * 60_000` gives :00, :15, :30, :45 on every device), so a scale-to-zero server wakes once per slot instead of once per device. Pending changes, reconnects, foreground events and error retries wait for the next slot; `jitterMs` spreads each run over a random window. The first run, re-enabling sync, and `syncNow()` stay immediate. A server batch hold wins over a slot that falls inside it. The slot clock re-reads the wall clock at least once a minute, so a suspended laptop or throttled tab catches up. With `align`, `intervalMs` is ignored. New exported type `AutoSyncAlign`.
- `subscribeSyncEnabled()`, `useDbSyncEnabled()`, and `useDbManualSync()` for the durable engine-owned sync preference.
- `{ signal }` options for `sync()` / `manualSync()`; `createHttpTransport()` and custom transports can receive the signal.
- `maxPullPages` (default 1000) and exported `PullPageLimitError`.
- Focused subpaths: `/testing`, `/worker`, `/presets`, `/utils`, `/locks`, and `/react/settings`.
- `createWorkerSyncTransport()` in `/worker`, with request correlation, optional timeout, cancellation, and disposal.

### Changed

- **Outbox durability:** each domain transaction's outbox inserts/deletes are committed as one TanStack transaction. New events use `syncStatus: "prepared"` until startup/sync recovery confirms the domain write. A hidden reserved `outboxjournal` collection stores fold write-ahead records; it is not part of the public `db.collections` surface.
- **Row convergence:** `rowversions` is now maintained for every synced collection as an applied-`globalSeq` watermark, not only when `conflictDetection` is enabled. Local-origin echoes are replayed when newer than the watermark instead of being skipped unconditionally.
- **Conflict contract:** `conflictDetection` now controls only whether `baseVersion` is sent upstream. Non-null `baseVersion` values are optimistic conflict tokens; servers should reject stale writes with `CONFLICT`. Events without `baseVersion` are ordinary last-write-wins writes.
- **Backend resets:** `backendMismatch: "resetCursor"` now clears materialized synced rows and watermarks, assigns a new client id, requeues retained non-`localOnly` history, commits the identity/cursor transition atomically, and rebuilds from the replacement backend.
- **Retry budget:** only server responses consume attempts or dead-letter events. Network/transport outages schedule backoff with the attempt count unchanged.
- **Platform helpers:** use `modules` instead of `load` and forward all shared options through one path, so `sendPrevious`, `compactOnWrite`, and `maxPullPages` now work consistently in browser, Node, and React Native helpers.
- **Defaults and indexes:** `pushBatchSize` defaults to 20 (clamped to 1–100); omitting an index's `indexType` now uses `BasicIndex`.
- **Sync preference:** `setSyncEnabled()` is async and persists the preference in `syncmeta`. An explicit `syncEnabled` config option still wins on startup; omit it to reuse the stored preference.
- **Deprecations:** root exports of `createMockSyncBackend`, Web Locks helpers, `createLazySingleton`/`resolveModules`/`defineCollections`, and push presets still work but are deprecated in favor of focused subpaths. Settings-specific React hooks remain under `/react/settings`.

### Fixed

- Same-row concurrent edits converge through always-maintained row watermarks.
- Prepared outbox writes and hidden `outboxjournal` recovery reconcile interrupted domain/outbox writes and compacted-chain replacements.
- Folded payloads always receive fresh event ids, so another tab cannot rewrite an event whose old payload is already in flight.
- Retryable failures cannot be overtaken by newer writes for the same row.
- Stale outbound dead letters are discarded instead of overwriting newer state.
- Conflict rollback no longer clobbers a newer local row-version head.
- Network/transport outages no longer consume retry attempts or dead-letter events the server never saw.
- `manualSync()` counts dead letters produced by post-sync inbox replay.

### Consumer migration notes

- **Most apps:** no change is required for normal `insert`, `update`, `delete`, and `useLiveQuery` usage.
- **Settings/polling layers:** remove mirrored `settings.syncEnabled` writes and query-based sync polling. Call `await db.setSyncEnabled(enabled)` and `const stop = db.startAutoSync({ ... })`; call `stop()` during unmount. `setSyncEnabled()` now returns a promise, so `void` it deliberately if you do not need to await it.
- **Sync config:** use `modules` in platform helpers. Keep `syncEnabled` undefined after the first run if the stored preference should win.
- **Server handlers:** reject writes whose non-null `baseVersion` is stale when `conflictDetection` is enabled. Do not depend on `previous` unless the client sets `sendPrevious: true`. Do not assume clients skip their own echoes by `clientId`; replay is watermarked and order-independent.
- **Raw outbox/inbox consumers:** treat `prepared` as transient and do not push or resolve those rows manually. Use the library APIs for recovery/compaction. `outboxjournal` is reserved and hidden.
- **Tests and fixtures:** the Node helper now actually forwards `compactOnWrite` and `sendPrevious`; assertions that depended on those options being dropped must be updated. The old worker-bridge example file was replaced by `createWorkerSyncTransport()` from `/worker`.
- **Custom transports:** the second `context?: { signal?: AbortSignal }` argument is optional, so existing transports keep working. Respect it to make `sync({ signal })` cancelable.

## [0.0.16] - 2026-10-18

### Added

- `sendPrevious` (default `false`). When `true`, push includes each event's local `previous` snapshot. Leave it off unless the server uses that pre-image. Sync, replay, and folding do not read it. See `docs/sync.md`.

### Changed

- Sync and compaction notes moved from `docs/compaction.md` to `docs/sync.md`.

## [0.0.15] - 2026-10-16

Switch to this if you edit the same rows often, or you want fewer round trips.

### Added

- `compactOnWrite` (default `true`). An update replaces the unsynced outbox chain
  for that row with one `compaction` event carrying `compactedAt`, instead of
  appending another update. The folded event keeps its place in the queue and its
  transaction, carries the full latest row (not a delta), and sends `compaction` /
  `compactedAt` on push. Set `compactOnWrite: false` only if the server must see
  every intermediate edit. Server guidance is in `docs/sync.md`: treat a compacted
  event as an ordinary full-row write.
- `db.compact()`. Folds unsynced insert/update tails that were written with
  compaction off, or that are still sitting as a chain. Already-synced events
  stay, so a later compact does not upload them again.
- `syncBatch` (`minEvents` and/or `delayMinutes`). Holds the push until enough
  unpushed rows are waiting or the delay has elapsed. Pull still runs. A held
  push is reported as `SyncResult.batchHold` (`SyncBatchLimitError` fields) and
  is not thrown. With `compactOnWrite`, `minEvents` counts outbox rows, so
  repeated edits of one row count once.

```ts
const db = createEventSourcedDB({
  // compactOnWrite: true is the default
  syncBatch: { minEvents: 20, delayMinutes: 10 },
  // ...
});

await db.compact();
```

### Changed

- `resetLocalReplica()` clears the stored backend id, so a client configured
  with `backendMismatch: "fail"` can adopt a rebuilt backend after a local reset.

## [0.0.14] - 2026-10-06

### Added

- `db.resetLocalReplica()`. Drops local rows and sync state for a fresh device
  replica. `localOnly` collections are kept. Refuses while unsynced changes are
  still in the outbox and throws `UnsyncedChangesError` unless you pass
  `{ discardPending: true }`.

## [0.0.13] - 2026-10-06

### Added

- `localOnly: true` on a collection definition. The collection stays on the
  device and does not write outbox events or participate in push/pull.

## [0.0.12] - 2026-10-06

### Added

- `db.getPushLimits()` / `db.setPushLimits()`. Read and change `pushBatchSize`
  and `maxPushBytes` after the database is created.

## [0.0.11] - 2026-10-06

### Added

- `maxPushBytes` and `syncPreset` on database creation, so a push batch stops
  on byte size as well as event count.
- `recordLocalEchoes` (also listed under 0.0.10). Set `false` to advance the
  pull cursor past this device's own events without writing resolved inbox
  echo rows.

## [0.0.10] - 2026-09-08

### Added

- `recordLocalEchoes` option (default `true`). Set `false` to advance the pull
  cursor past this device's own events without writing resolved inbox echo rows.

## [0.0.9] - 2026-09-08

### Added

- `useSyncStatus` / `useEnsureDb` on `event-sourced-collection/react`
- `useManualSync({ db })` so `syncing` follows `subscribeSyncStatus` (load sync + manual)

## [0.0.7] - 2026-08-09

Reliability-focused release: dead-lettering, backend identity, retries, conflict detection, multi-tab locking, React helpers, and published examples.

### Added

- Dead-letter collection for permanently rejected or exhausted outbound/inbound events
- `backendId` / `backendMismatch` handling (`resetCursor` | `fail` | `ignore`) and `BackendMismatchError`
- Retry config with exponential backoff; batched push that preserves earlier batch progress on failure
- `getSyncStatus()` / `subscribeSyncStatus()` for pending/failed/synced observability
- `pruneSyncedEvents()` to compact confirmed outbox and resolved inbox rows
- Optional conflict detection via `rowversions` + `baseVersion`
- Lifecycle `hooks` (`onMutation`, `onSyncStart`, `onEventPushed`, `onBackendMismatch`, `onDeadLetter`, …)
- Event schema evolution: `eventSchemaVersion`, `upcastEvent`, `unknownEventHandling`
- Multi-tab sync lock via Web Locks (`createWebLocksSyncLock`, `supportsWebLocks`); `lock: null` to opt out
- `createMockSyncBackend()` for in-memory push/pull tests (pagination, rejections, backend reset)
- `event-sourced-collection/react` entry: `useManualSync`, `useSyncEnabled`, `formatManualSyncMessage`
- Published examples: `examples/web-worker-sync/` (Dedicated Worker transport) and `examples/postgres-sync-server/`
- Repository and bugs metadata on the package

### Changed

- Sync transport surface expanded (`SyncLock`, `SyncStatus`, `RetryConfig`, prune/hook types, …)
- Package `files` now includes `examples/`

## [0.0.6] - 2026-06-24

### Changed

- Documentation and project-structure guidance for browser apps (`collections.ts`, settings, sync wrappers)

## [0.0.5] - 2026-06-24

### Added

- `CollectionIndexDef` and typed collection index registration on defs

## [0.0.2] - 2026-06-24

### Added

- `createLazySingleton()` for deferred DB init (`ensure` / `proxy` / `reset`)
- `ARCHITECTURE.md` shipped with the package

## [0.0.1] - 2026-06-23

### Added

- Initial release: `createEventSourcedDB`, browser and React Native helpers
- Outbox / inbox sync over `SyncTransport` or `createHttpTransport`
- `createEventSourcedLogger`, `generateEventId` (UUIDv7)
- Platform entry points: `event-sourced-collection/browser`, `event-sourced-collection/react-native`

[0.0.15]: https://github.com/tigawanna/locally-first/releases/tag/v0.0.15
[0.0.14]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.14
[0.0.13]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.13
[0.0.12]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.12
[0.0.11]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.11
[0.0.10]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.10
[0.0.7]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.7
[0.0.6]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.6
[0.0.5]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.5
[0.0.2]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.2
[0.0.1]: https://www.npmjs.com/package/event-sourced-collection/v/0.0.1
