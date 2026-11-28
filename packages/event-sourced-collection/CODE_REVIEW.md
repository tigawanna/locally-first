# Event-sourced collection code review

Review date: 2026-11-28

Status: correctness, API-boundary, and efficiency findings addressed.

Paths are relative to this package unless stated otherwise.

## Correctness findings

### Critical — fixed

- [x] **C1 — Domain mutations and outbox writes are not atomic.**
      Outbox changes for one domain transaction are now committed in one TanStack
      transaction. New rows start as `prepared`; startup and sync reconcile them
      against materialized domain state before they can be pushed. Folds are written
      to a hidden durable `outboxjournal` first, so a rolled-back domain write can
      restore the exact chain that was replaced. Multi-row append failures and fold
      rollback are covered by regression tests.

- [x] **C2 — Cross-tab compaction can reuse an in-flight event id with a new
      payload.** Every changed folded payload now receives a fresh event id. Queue
      position and transaction identity are preserved independently. A two-context
      in-flight push regression verifies that server idempotency cannot discard the
      newer value.

- [x] **C3 — Concurrent edits to one row do not converge.** `rowversions` now
      always maintains a per-row applied-`globalSeq` watermark. Replay ignores stale
      events, and push confirmation re-applies the authoring client's event when it
      is at least as new as the watermark. `conflictDetection` now controls only
      whether `baseVersion` is sent upstream.

### High — fixed

- [x] **H1 — Retryable failures allow newer row updates to overtake older ones.**
      Push stops after a retryable failure, and batching avoids placing two writes
      for the same row in separate transaction groups within one request.

- [x] **H2 — Backend reset metadata is not atomic.** Backend id, client id, and
      cursor reset are committed in one `syncmeta` update. The identity change is the
      final commit marker, so an interrupted reset is retried safely.

- [x] **H3 — Backend reset does not rebuild authoritative local state.**
      `resetCursor` now clears materialized synced collections and row watermarks,
      issues a new client id, requeues retained history, and pulls from zero. Rows
      that existed only in the old backend are removed.

- [x] **H4 — Retrying an old dead letter can overwrite newer synced state.**
      Superseded outbound dead letters are discarded. Current retries re-apply
      through the row watermark instead of unconditionally replacing the head.

- [x] **H5 — `localOnly` collections can be re-uploaded after backend reset.**
      Reset requeueing and normal push selection both exclude current local-only
      collection ids.

- [x] **H6 — Platform helpers silently ignore shared options.** Browser, Node,
      and React Native now use one `sharedDbOptions` forwarding point, including
      `compactOnWrite`, `sendPrevious`, and `maxPullPages`.

- [x] **H7 — Offline failures spend the retry budget.** Network/transport
      outages now back off without incrementing `attemptCount`; only actual server
      responses consume retry attempts or dead-letter an event.

### Medium and low — fixed

- [x] **M1 — Conflict rollback can clobber a newer row-version head.**
      Rollback is conditional on the rejected event still being the head.

- [x] **M2 — `manualSync()` undercounts replay dead letters.** Post-sync replay
      now adds `outcome.deadLettered` to the result.

- [x] **M3 — User schema versions are coupled to internal queue schemas.**
      Internal collections use `INTERNAL_SCHEMA_VERSION`; domain collections keep
      the configured default. Existing databases upgrading from a non-default
      legacy internal schema should be validated in a migration test before release.

- [x] **M4 — The conflict contract contradicts itself.** The chosen contract is
      optimistic conflict detection: when `conflictDetection` is enabled, servers
      should reject stale `baseVersion` writes with `CONFLICT`.

- [x] **M5 — Documentation has drifted.** Quick starts, option docs, defaults,
      server examples, and workspace consumers are aligned with the implemented API.

- [x] **M6 — Internal hot-query indexes are missing.** Outbox/inbox now index
      sync state, ordering keys, retry time, and timestamps. Query-helper parity is
      still verified against in-memory filtering.

- [x] **M7 — Sync-status subscriptions scan the full outbox.** Pending/failed
      counters are maintained incrementally from collection changes.

## API boundary review

### Keep in the library

- [x] Collection registry, keys, indexes, and `localOnly`
- [x] Mutation capture, outbox/inbox, retries, batching, and compaction
- [x] Dead letters, cursor/backend identity, and locking
- [x] Schema upcasting, hooks, logger sinks, and sync status
- [x] `sendPrevious`, `compactOnWrite`, and `syncBatch`

### Optional subpaths and deprecations

- [x] `createMockSyncBackend` → `event-sourced-collection/testing`
- [x] Web Locks helpers → `event-sourced-collection/locks`
- [x] Hosting presets → `event-sourced-collection/presets`
- [x] Generic singleton/module utilities → `event-sourced-collection/utils`
- [x] Generic worker RPC bridge → `event-sourced-collection/worker`
- [x] Settings-specific React helpers → `event-sourced-collection/react/settings`
- [x] Legacy root exports remain temporarily for compatibility and are marked
      deprecated.

### Keep in userland

- [x] Server schema, migrations, authentication, authorization, and tenant scoping
- [x] PostgreSQL transaction strategy and retention jobs
- [x] Conflict-resolution UI and domain-specific field merging
- [x] Domain read models/materializers
- [x] Bundler-specific worker construction

## Missing features and efficiency work

- [x] **F1 — Framework-neutral auto-sync controller.** `db.startAutoSync()`
      coalesces new pending events, syncs on startup/reconnect/foreground, respects
      sync-enabled/connectivity gates, schedules retry and `syncBatch` delays, and
      stops on disposal or abort.

- [x] **F2 — Durable, observable sync preference.** `setSyncEnabled()` persists
      to `syncmeta`; `subscribeSyncEnabled()`, `useDbSyncEnabled()`, and
      `useDbManualSync()` expose engine-owned state without a domain settings row.

- [x] **F3 — Canonical HTTP quick start.** Docs/examples use
      `createHttpTransport`; redundant fetch and client-id persistence setup is
      removed where no special identity semantics are needed.

- [x] **F4 — Worker transport add-on.** `createWorkerSyncTransport()` provides
      request correlation, timeout, and disposal while worker construction remains
      userland.

- [x] **F5 — `defineCollections()` and real `BasicIndex` default.** Collection
      definitions can be reused for both type aliases and runtime registries.

- [x] **F6 — Cancellation and pull safety.** `sync()`/`manualSync()` accept an
      `AbortSignal`; HTTP and custom transports receive it; replay checks it; and
      `maxPullPages` reports `PullPageLimitError`.

- [x] **F7 — Evaluate opt-in delta update payloads.** Evaluated and deliberately
      deferred. A patch protocol changes `OutboundEvent`/`ServerEvent`, replay,
      compaction, mock/server implementations, and mixed-version compatibility. It
      should be designed as a versioned opt-in wire format rather than smuggled into
      the current full-row contract.

## Validation

- [x] Reproduced failures have permanent regression tests.
- [x] The 10,000-event compaction e2e verifies 20 surviving events (two per row).
- [x] `vp test run` passes.
- [x] `vp run check-types` passes.
- [x] `vp run build` and export checks pass.
- [x] Public docs/examples match the implemented API.
