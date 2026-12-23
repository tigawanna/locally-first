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

**Default:** `"fail"`

The server should return a stable `backendId` on every pull. It names the event log, so
a device can tell when it reaches a different one: a wiped database, a new host on the
local network, or a cloud server instead of the local one.

| Policy          | Behavior                                                                                                                                                  | When                                                               |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `"fail"`        | Stops with `BackendMismatchError`. Nothing is pushed, applied or deleted, and unsynced changes stay queued. Syncing resumes when the known server is back | **Default.** Safe whenever a device can reach more than one server |
| `"resetCursor"` | Rebuilds the local copy: clears synced rows, uploads retained outbox history, and pulls from zero                                                         | You replaced the server on purpose, or in development              |
| `"ignore"`      | Keeps the old cursor and rows                                                                                                                             | Almost never; the client will usually stop receiving new events    |

**What `"fail"` guarantees.** Before a push, the client asks the server which one it is,
which costs one small extra pull and only happens when there is something to push. Every
pulled page is checked too, and so is `retryDeadLetter()`.

**What it cannot detect:**

- A server that never sends `backendId`. There is nothing to compare.
- Two servers that use the same `backendId` for different logs. Only copy the id
  together with the whole log, and never let both copies accept pushes.
- A server swapped in the instant between the check and the push, unless it also returns
  `backendId` in its push response.

**Moving to a new server on purpose.** From safest to most destructive:

1. Copy the event log to the new server with the same `backendId` and `globalSeq`
   values, then retire the old one. Devices notice nothing.
2. Open the database with `backendMismatch: "resetCursor"` once the user has agreed. This
   device's retained history is uploaded, including queued changes. Rows that only the
   old server had disappear from this device, and events removed by `pruneSyncedEvents`
   cannot be uploaded again.
3. Call `db.resetLocalReplica()` to drop the local copy and start from the new server. It
   refuses while changes are waiting unless you pass `discardPending`.

The rebuild authors no delete events. It issues a new client ID so this device's own
history can replay, clears old `baseVersion` values, and records the new identity last,
so a crash part-way repeats it safely. `localOnly` collections are kept.

```ts
backendMismatch: "fail",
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

## Loading less at startup: `eventHistory` and `loading`

**Default:** `"all"` for both. Every row is read into memory before `ensureDb()`
resolves.

Two independent switches. Neither changes what is stored, so you can turn them on
or off between releases without a migration.

| Option                                 | What stays on disk                                          | What the app has to change                                                                     |
| -------------------------------------- | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `eventHistory: "onDemand"` (whole DB)  | Finished `outbox` and `inbox` events and all row watermarks | Nothing, unless it reads `outbox`, `inbox` or `rowversions` through `state`, `get()` or `size` |
| `loading: "onDemand"` (one collection) | Every row of that collection, until a query asks for it     | Screens ask for the rows they need with `where`; existence checks use `queryOnce`              |

**React Native and Node:** start with `eventHistory: "onDemand"`. It is the bigger
gain, needs no app changes, and writes stay as fast as before.

**Browser:** it is a trade. Opening and pushing get much faster, but after every
commit TanStack DB reads an on-demand collection's active queries again, so an edit
takes longer to reach the disk (the screen still updates at once). Turn it on when
opening speed matters more, and leave it off for an app that writes constantly.
Measurements: `apps/bench-web/RESULTS.md` in the repository.

### Let the query decide how much to load

There is no "load the newest 20" setting, because the query already says it. With
`loading: "onDemand"`, TanStack DB turns `where` and `orderBy` into SQL. **It does
not pass `limit` to SQLite**: `orderBy(...).limit(20)` alone reads and parses every
row, then keeps 20. In the browser it does so again after each edit to the
collection. Add a `where` on an indexed field to read only what you show.

```ts
const collections = defineCollections({
  movies: {
    getKey: (movie: Movie) => movie.id,
    loading: "onDemand",
    indexes: [{ select: (movie: Movie) => movie.addedAt, name: "by-added-at" }],
  },
  // Small, and read with get() while the app starts: keep the default.
  settings: { getKey: (settings: AppSettings) => settings.id },
});
```

**Web app:** the newest month first, and a button that reaches further back.

```tsx
import { gte, useLiveQuery } from "@tanstack/react-db";

const month = 30 * 24 * 60 * 60 * 1000;

function MovieList() {
  const [addedSince, setAddedSince] = useState(() => Date.now() - month);
  const { data: movies } = useLiveQuery(
    (q) =>
      q
        .from({ movie: db.collections.movies })
        .where(({ movie }) => gte(movie.addedAt, addedSince))
        .orderBy(({ movie }) => movie.addedAt, "desc"),
    [addedSince],
  );

  return (
    <>
      {movies.map((movie) => (
        <MovieRow key={movie.id} movie={movie} />
      ))}
      <button onClick={() => setAddedSince((since) => since - month)}>Show older</button>
    </>
  );
}
```

**React Native app:** the same query, reaching back when the list nears its end.

```tsx
const { ensureDb, db } = createReactNativeEventSourcedDB({
  collections,
  eventHistory: "onDemand",
  sync,
  modules,
});

function MoviesScreen() {
  const [addedSince, setAddedSince] = useState(() => Date.now() - month);
  const { data: movies } = useLiveQuery(
    (q) =>
      q
        .from({ movie: db.collections.movies })
        .where(({ movie }) => gte(movie.addedAt, addedSince))
        .orderBy(({ movie }) => movie.addedAt, "desc"),
    [addedSince],
  );

  return (
    <FlatList
      data={movies}
      keyExtractor={(movie) => movie.id}
      renderItem={({ item }) => <MovieRow movie={item} />}
      onEndReached={() => setAddedSince((since) => since - month)}
    />
  );
}
```

Any indexed `where` works the same way: `eq(movie.status, "watching")` loads one
shelf, `eq(movie.id, id)` loads one detail screen.

### What to watch for with `loading: "onDemand"`

- `get()`, `has()`, `size` and `state` see only rows that a query has loaded. A row
  missing from memory may be on disk. Check with `queryOnce`:

  ```ts
  const [stored] = await queryOnce((q) =>
    q.from({ settings: db.collections.settings }).where(({ settings }) => eq(settings.id, "app")),
  );
  if (!stored) await db.collections.settings.insert(defaults).when("settled");
  ```

- Code that seeds defaults with `if (!collection.get(id)) collection.insert(...)`
  finds nothing on every start. The insert cannot overwrite the stored row: it rolls
  back and `when("settled")` rejects with `RowAlreadyExistsError`. Fix the check, or
  keep `"all"` for that collection.
- `update()` and `delete()` need the row in memory, as on any screen that shows it.
- Rows stay in memory after their query ends. Memory grows with what the user
  opens, up to what `"all"` would have used.
- Totals such as "1,204 movies" need every matching row, so they read them all.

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
  backendMismatch: "fail",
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
