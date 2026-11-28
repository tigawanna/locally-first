# Config options usage guide

Most apps only need `collections`, `sync`, and `modules`. Browser, Node, and React
Native helpers all use `modules` (an object or an object/async callback), never
`load`. The remaining options tune schema evolution, concurrent edits, server
resets, batching, and flaky networks.

Hover any option in your editor for its JSDoc summary. This page explains **what it
does**, **when to use it**, **when to leave it alone**, and **copy-paste examples**.

Design internals: [ARCHITECTURE.md](../ARCHITECTURE.md). Quick start:
[README.md](../README.md).

---

## Mental model

Every local `insert` / `update` / `delete` appends a durable **prepared outbox**
event. Prepared rows are not pushed until the matching domain mutation commits or
startup recovery confirms the materialized row state. A hidden `outboxjournal`
collection records outbox-chain replacements so an interrupted write can be
finished or rolled back safely.

With `compactOnWrite` (the default), a later update replaces the unsynced chain for
that row with one event carrying the **full latest row**, not a delta. Sync pushes
due outbox events, pulls server events into the **inbox**, and replays them into
collections. Per-row watermarks are always maintained so replay is idempotent and
same-row concurrent edits converge on server order.

```ts
const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections: appCollections,
  sync: createHttpTransport({ push: "/api/sync/events", pull: "/api/sync/events" }),
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const platform = await import("@tanstack/browser-db-sqlite-persistence");
    return { ...platform, createCollection };
  },
});
```

---

## `syncEnabled`

**Default for a new database:** `true`

The engine-owned preference gates push/pull without tearing down the DB. Mutations
still queue locally. The value is persisted in `syncmeta`; after the first run,
omitting `syncEnabled` reuses the stored preference. Passing an explicit value
overrides it, which is useful for authentication or tenant gates.

`setSyncEnabled` is **async and durable**. Await it before reporting success.
`subscribeSyncEnabled` emits the current value immediately and then every change.

**Use when:** users can pause background sync.

**Skip when:** sync should always run; leave the default and do not write a
settings row just to mirror this preference.

```ts
const database = await ensureDb();
await database.setSyncEnabled(false);

const unsubscribe = database.subscribeSyncEnabled((enabled) => {
  console.info("sync enabled", enabled);
});

// React:
const syncEnabled = useDbSyncEnabled(database);
```

Prefer `db.startAutoSync()` over a settings-gated polling hook. It observes the
same engine preference automatically.

---

## `startAutoSync(options?)`

Starts framework-neutral sync scheduling and returns `{ stop, syncNow }`.

| Option         | Default | Meaning                                                          |
| -------------- | ------- | ---------------------------------------------------------------- |
| `intervalMs`   | `0`     | Periodic fallback; omit for event/connectivity-driven sync only. |
| `debounceMs`   | `250`   | Coalesces outbox changes into one run.                           |
| `onPending`    | `true`  | Schedules sync when pending outbox rows change.                  |
| `isOnline`     | online  | Platform-neutral connectivity check.                             |
| `retryDelayMs` | `5000`  | Delay before retrying a failed automatic run.                    |
| `onError`      | none    | Observes results containing errors.                              |
| `signal`       | none    | Stops the controller and aborts its current sync.                |

The controller schedules an initial run, responds to browser reconnect/foreground
events, and respects the durable `syncEnabled` preference. Re-enabling sync schedules
an immediate run. `stop()` removes listeners/timers and aborts the current run.
`syncNow()` coalesces with an in-flight or scheduled run.

```ts
const autoSync = database.startAutoSync({
  intervalMs: 60_000,
  debounceMs: 250,
  isOnline: () => navigator.onLine,
  onError: (result) => console.warn(result.errors),
});

// Later:
await autoSync.syncNow();
autoSync.stop();
```

Authentication, tenant selection, server authorization, retention policy, and
conflict-resolution UI remain application concerns. Reapply app gates through
`setSyncEnabled` or by closing/recreating the DB when identity changes.

---

## `eventSchemaVersion` + `upcastEvent`

**Defaults:** `eventSchemaVersion: 1`, no upcaster

Every outbound event is stamped with `eventSchemaVersion`. On replay, an event with
a different version is passed through `upcastEvent`, if provided. Return a rewritten
event, or `null` to record it as skipped without applying it.

**Use when:** you ship a breaking row-shape change and old devices or server events
still exist.

**Do not bump casually:** leaving it at `1` is fine until the first breaking change.
Without an upcaster, older events are applied as-is with a warning and newer events
are refused according to `unknownEventHandling`.

Not the same as `schemaVersion` — that is the **local SQLite** persisted-collection
version, not the wire event version.

```ts
createBrowserEventSourcedDB({
  // …
  eventSchemaVersion: 2,
  upcastEvent: (event) => {
    if (event.collectionId !== "todos") return event;
    if (event.schemaVersion >= 2) return event;

    // v1 stored `done: boolean`; v2 uses `status`.
    const payload = { ...event.payload };
    if ("done" in payload) {
      payload.status = payload.done ? "complete" : "pending";
      delete payload.done;
    }
    return { ...event, payload, schemaVersion: 2 };
  },
});
```

---

## `pullOverlap`

**Default:** `0`

Each pull starts at `max(0, pullCursor - pullOverlap)`. Replay is idempotent by
inbox event ID and row watermark, so duplicates are cheap.

**Use when:** the server can assign `global_seq` before a row is visible to readers
(the Postgres `BIGSERIAL` race). A small value such as `5` is belt-and-suspenders if
you also fix the server with an advisory lock or visibility ceiling.

**Leave at 0 when:** sequence assignment and commit visibility are already ordered.
Overlap narrows the race window; it does not replace correct server sequencing.

```ts
pullOverlap: 5,
```

---

## `maxPullPages`

**Default:** `1000`

Caps advancing pages fetched by one pull. A server that keeps returning
`hasMore: true` with a moving cursor eventually reports exported
`PullPageLimitError` instead of looping forever. Completed pages keep their
progress.

```ts
maxPullPages: 1000,
```

---

## `conflictDetection`

**Default:** `false`

Row watermarks are always maintained, independently of this option. The mutation
hook always captures the current row version locally as `baseVersion` for recovery.
`conflictDetection` controls only whether push sends that value or sends `null`.

When enabled, servers **SHOULD** compare `baseVersion` with the row's current server
head and reject stale writes with `code: "CONFLICT"` and `retryable: false`. The
client moves that event to `deadletter` with `reason: "conflict"`. If it is still the
row head, the previous watermark is restored; a newer local mutation is not
clobbered.

**Turn on when:** multiple devices can edit the same row before syncing and the
server should reject stale writes rather than apply last write wins.

**Leave off when:** the server intentionally accepts last write wins. Same-row
replicas still converge because watermarks and replay do not depend on this flag.

```ts
conflictDetection: true,
```

Server-side sketch:

```ts
if (event.baseVersion && currentHead !== event.baseVersion) {
  return {
    eventId: event.eventId,
    message: "Row changed since this edit",
    code: "CONFLICT",
    retryable: false,
  };
}
```

Conflict resolution is userland: show both versions, let the user reapply on top of
the current row, or discard. The package does not merge fields or automatically
rebase. See [sync.md](./sync.md) for the server contract.

---

## `compactOnWrite`

**Default:** `true`

An update folds the unsynced insert/update tail for that row into one event with
`compaction: true` and `compactedAt`. The replacement carries the full latest row;
it is not a delta patch. Synced events are untouched, and a fold never rewrites a
row whose push is in flight.

The hidden `outboxjournal` records the replacement before the chain is swapped.
Prepared outbox writes plus startup recovery close the crash window between the
outbox append and the domain-state write.

**Set `false` when:** the server must receive every intermediate edit. Call
`db.compact()` later to fold eligible chains explicitly.

```ts
compactOnWrite: (false, await database.compact());
```

This option is forwarded by the browser, Node, and React Native helpers.

---

## `sendPrevious`

**Default:** `false`

The local outbox always stores the pre-image for updates/deletes. By default push
omits it. Set `sendPrevious: true` only when the server uses that pre-image, for
example in a userland history/diff UI. Sync, replay, and compaction do not read it.

```ts
sendPrevious: true,
```

This option is forwarded by every platform helper. If your server does not need
pre-images, omit the `previous` column or ignore incoming values.

---

## `retry`

**Defaults:** `maxAttempts: 8`, `baseDelayMs: 1000`, `maxDelayMs: 5 minutes`

Applies to **retryable** push failures. Each attempt doubles the delay from
`baseDelayMs` up to `maxDelayMs`. Non-retryable rejections (including `CONFLICT`)
and exhausted attempts move the event to `deadletter` and remove it from the
outbox. The same attempt budget bounds inbound replay failures.

**Tune when:**

- Networks are flaky → raise `maxAttempts` or `maxDelayMs`.
- You want faster failure surfacing in UI → lower `maxAttempts`.
- Server rate-limits → raise `baseDelayMs`.

Network/transport errors do not spend this budget: the server never saw the request,
so the event is retried after backoff with its attempt count unchanged. Only actual
server responses consume attempts. `startAutoSync({ isOnline })` can still avoid
deliberate offline calls.

```ts
retry: {
  maxAttempts: 8,
  baseDelayMs: 1_000,
  maxDelayMs: 5 * 60_000,
},
```

Recover later:

```ts
// Outbound: pushes current entries directly; inbound: requeues and replays.
await db.retryDeadLetter();
await db.retryDeadLetter(eventId);
await db.discardDeadLetter(eventId);
```

If a direct outbound retry still fails, the event stays in `deadletter`; it is not
put back on the automatic outbox path.

---

## `pushBatchSize`

**Default:** `20`, clamped to `1–100`

Caps how many outbox events go in one push request. Events sharing a `txId` stay
together even when that exceeds the cap, because the server must commit each client
transaction atomically.

**Raise when:** bulk imports need fewer round trips and the server/gateway accepts
larger bodies.

**Lower when:** you want finer-grained progress or failure isolation.

```ts
pushBatchSize: 20,
```

---

## `maxPushBytes` + `syncPreset`

**Default:** no byte cap (`maxPushBytes: null`)

`maxPushBytes` caps the JSON body of a normal batch. A batch closes before it would
exceed the cap. A single event or indivisible transaction larger than the cap is
dead-lettered with `PAYLOAD_TOO_LARGE` instead of being sent. If the server still
returns HTTP 413, the client halves the batch and retries down to single events.

`syncPreset` supplies starting limits for common hosts:

| Preset       | `pushBatchSize` | `maxPushBytes` |
| ------------ | --------------- | -------------- |
| `default`    | `20`            | `null`         |
| `serverless` | `25`            | `4_000_000`    |
| `vercel`     | `10`            | `3_500_000`    |

Explicit values override the preset. Read or change the resolved limits at runtime:

```ts
db.getPushLimits();
db.setPushLimits({ pushBatchSize: 10, maxPushBytes: 1_000_000 });
db.setPushLimits({ maxPushBytes: null }); // remove the byte cap
```

Import presets from `event-sourced-collection/presets` in new code.

---

## `syncBatch`

**Default:** unset (every sync may push)

Holds the **push** until either `minEvents` unpushed outbox rows are waiting or
`delayMinutes` have passed since the last successful push. Pull still runs. With
both limits, whichever arrives first allows the push. A failed push does not restart
the delay clock.

With `compactOnWrite`, repeated edits of one row stay one event, so `minEvents`
follows dirty rows rather than keystrokes. A held sync resolves with `batchHold` set;
it does not throw.

```ts
syncBatch: { minEvents: 20, delayMinutes: 10 },
```

---

## `backendMismatch`

**Default:** `"resetCursor"`

The server should return a stable `backendId` on pull. If it changes, the old pull
cursor and materialized replica no longer describe the replacement store.

| Policy          | Behavior                                                                                       | When                                                             |
| --------------- | ---------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| `"resetCursor"` | Authoritative local replica rebuild, then pull from zero and re-upload retained outbox history | **Default.** Safest recovery for a wiped/recreated backend.      |
| `"fail"`        | Surface `BackendMismatchError`; leave local state alone                                        | An operator must intervene before accepting the new backend.     |
| `"ignore"`      | Keep the old cursor and replica                                                                | Almost never; the client will usually stop receiving new events. |

The reset clears synced user rows, inbox rows, and row watermarks without authoring
delete events. It issues a new client ID so this device's own history can replay,
requeues retained outbox events, clears their old `baseVersion`, resets the cursor,
and records the new backend identity as the commit marker. `localOnly` collections
are preserved. Events already removed by `pruneSyncedEvents` cannot be recovered.

```ts
backendMismatch: "resetCursor",
```

Listen with `hooks.onBackendMismatch` for a toast or analytics event.

---

## `hooks`

**Default:** none

Optional fire-and-forget observers around the lifecycle. A throwing hook is logged
and swallowed so it cannot break sync. Do not mutate arguments or use hooks for
authorization, retention, or conflict-resolution control flow.

```ts
const hooks: EventSourcedHooks = {
  onReady: ({ clientId, pullCursor }) => {
    console.info("[sync] ready", { clientId, pullCursor });
  },
  onSyncComplete: ({ trigger, result }) => {
    if (result.deadLettered > 0) {
      toast.warning(`${result.deadLettered} event(s) need attention`);
    }
  },
  onDeadLetter: (entry) => {
    console.warn("[sync] dead letter", entry.eventId, entry.reason);
  },
  onBackendMismatch: ({ expected, received, policy }) => {
    console.warn("[sync] backend changed", { expected, received, policy });
  },
  onSyncError: ({ phase, error }) => {
    console.error(`[sync] ${phase} failed`, error);
  },
};
```

Full list: `onReady`, `onMutation`, `onSyncStart`, `onSyncComplete`, `onSyncError`,
`onEventPushed`, `onEventApplied`, `onEventSkipped`, `onDeadLetter`,
`onBackendMismatch`.

---

## `clientId`

**Default:** generated once and persisted in `syncmeta`

The default is already stable across reloads and scoped to the database file. It is
stamped on outbound events and used to recognize this device's echoes after outbox
pruning. Do not add manual `localStorage` identity setup for normal apps.

Pass your own only when you intentionally need a different stable identity. For
example, cloned SQLite files should receive distinct client IDs so each clone does
not treat the other's events as its own.

```ts
// Intentional clone identity, supplied by your app's provisioning step:
createBrowserEventSourcedDB({
  // …
  clientId: cloneIdentity,
});
```

`resetLocalReplica()` and a backend-mismatch rebuild issue a fresh client ID
automatically.

---

## `unknownEventHandling`

**Default:** `"skip"`

If the server sends an event for a collection this client does not register,
`"skip"` records it in the inbox as resolved with a `skipReason` and keeps draining
later events. `"fail"` halts the pull so the event retries next time.

```ts
unknownEventHandling: "skip",
```

Use `"fail"` when you would rather stall than diverge during a staged rollout.

---

## `schemaVersion` and collection indexes

`schemaVersion` is the **local persisted-collection** version, not the wire event
version. Each collection can override the database default.

Indexes are opt-in. `indexType` defaults to `BasicIndex`, so most definitions only
need `select` and an optional `name`.

```ts
collections: defineCollections({
  todos: {
    getKey: (todo) => todo.id,
    schemaVersion: 1,
    indexes: [
      { select: (todo: Todo) => todo.userId, name: "by-user" },
      { select: (todo: Todo) => todo.status, name: "by-status" },
    ],
  },
});
```

Use `defineCollections` to avoid declaring the same map once for `AppDb` and again
for the runtime registry.

---

## Browser-only: `lock` / `databaseName`

`createBrowserEventSourcedDB` defaults to a **Web Locks** sync lock so only one tab
pushes/pulls at a time (`lockName` defaults to `databaseName`). Other contexts
return `{ deferred: true }` immediately rather than queueing duplicate work.

```ts
// Default: one tab syncs.
createBrowserEventSourcedDB({ databaseName: "my-app.sqlite" /* … */ });

// Opt out only when independent tab syncing is intentional.
createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  lock: null,
  // …
});
```

The lock serializes sync, not local writes. Standalone lock helpers are available
from `event-sourced-collection/locks`.

---

## Cancelling `sync()` / `manualSync()`

Both accept `{ signal }`. The signal cancels queued work, transport calls, and replay
loops. `createHttpTransport` forwards it to `fetch`; custom transports receive it as
their optional second argument and must forward it to their own I/O.

```ts
const controller = new AbortController();
const syncing = database.sync({ signal: controller.signal });
controller.abort();
await syncing;
```

---

## Suggested starting config

```ts
const collections = defineCollections({
  users: { getKey: (user: User) => user.id },
  todos: { getKey: (todo: Todo) => todo.id },
  settings: { getKey: (settings: AppSettings) => settings.id },
});

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections,
  sync: createHttpTransport({
    push: "/api/sync/events",
    pull: "/api/sync/events",
    headers: () => ({ Authorization: `Bearer ${getAccessToken()}` }),
  }),
  // Omit syncEnabled to reuse the durable engine preference.
  eventSchemaVersion: 1,
  pullOverlap: 5,
  maxPullPages: 1000,
  conflictDetection: true, // only if the server checks baseVersion
  retry: { maxAttempts: 8, baseDelayMs: 1_000, maxDelayMs: 5 * 60_000 },
  pushBatchSize: 20,
  maxPushBytes: 1_000_000,
  backendMismatch: "resetCursor",
  hooks: {
    onSyncError: ({ phase, error }) => console.error(phase, error),
    onDeadLetter: (event) => console.warn("dead letter", event.eventId, event.reason),
  },
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const platform = await import("@tanstack/browser-db-sqlite-persistence");
    return { ...platform, createCollection };
  },
});

const database = await ensureDb();
const autoSync = database.startAutoSync({ intervalMs: 60_000 });
```

Omit anything you are happy with at its default. Server/auth/tenant policy,
retention/compaction jobs, and conflict-resolution UI stay in your application.
