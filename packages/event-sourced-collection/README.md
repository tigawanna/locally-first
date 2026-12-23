# event-sourced-collection

Event-sourced local-first database on top of TanStack DB persistence. Every `insert`, `update`, and `delete` is captured as a durable outbox event and synced to your backend when online.

Design decisions, sync pipeline, and open issues: [ARCHITECTURE.md](./ARCHITECTURE.md)  
Config options deep-dive (when to use each knob): [docs/usage.md](./docs/usage.md)  
Server contract, schema, and compaction: [docs/sync.md](./docs/sync.md)  
Design for syncing over a local network, not built yet: [docs/lan-sync.md](./docs/lan-sync.md)  
Release history: [CHANGELOG.md](./CHANGELOG.md)

## Install

```bash
npm install event-sourced-collection @tanstack/db @tanstack/db-sqlite-persistence-core
```

Plus a platform package:

```bash
# Browser
npm install @tanstack/browser-db-sqlite-persistence

# React Native
npm install @tanstack/react-native-db-sqlite-persistence
```

## Project structure

Keep the local DB in **one folder**. Only `collections.ts` is required; everything else is optional layering.

### Minimal (most apps)

```
src/
└── db/
    └── collections.ts     # types + push/pull + createBrowserEventSourcedDB
                           # exports: db, ensureDb, row types
```

Wire once at app mount:

```
app layout / root
  └─ await ensureDb()      # then use db.collections.* anywhere
```

Components import `db` for reads/writes. Call `db.manualSync()` / `db.sync()` when you want sync — no wrapper file needed.

### Recommended (settings toggle + background sync)

```
src/
├── db/
│   ├── collections.ts     # required — definitions + types + transport + DB factory
│   └── settings.ts        # optional — seed domain settings such as theme/language
│
├── components/            # or your app shell
│   └── SyncRunner.tsx     # optional — ensureDb + db.startAutoSync()
│
└── routes/…/settings/     # optional — useDbSyncEnabled + await db.setSyncEnabled()
```

| File                   | Required? | Role                                                                                            |
| ---------------------- | --------- | ----------------------------------------------------------------------------------------------- |
| `db/collections.ts`    | **Yes**   | `defineCollections`, sync transport, `createBrowserEventSourcedDB` → `ensureDb` + `db`          |
| `db/settings.ts`       | No        | Seeds a `"app"` domain-settings row; does not mirror the engine's sync preference               |
| `SyncRunner.tsx`       | No        | One effect: `ensureDb()`, then `db.startAutoSync()`; stops the controller on unmount            |
| Settings route         | No        | `useDbSyncEnabled(db)` + `await db.setSyncEnabled(checked)`                                     |
| `sync-events.ts`       | No        | Thin `db.sync({ signal })` / `db.manualSync({ signal })` wrappers when you want an API boundary |
| Custom sync-preference | No        | Use `subscribeSyncEnabled` or `useDbSyncEnabled` from `event-sourced-collection/react`          |

**Do not scatter** sync helpers under `hooks/`, `services/`, and `components/` all at once. If you need a hook, put it next to `SyncRunner` or call the package hooks from the shell.

### What each layer talks to

```
┌─────────────────────────────────────────────────────────┐
│  UI (notes, settings, buttons)                          │
│    import { db } from "@/db/collections"                │
│    db.collections.todos.insert(…)                       │
│    db.manualSync()  /  useDbManualSync from package     │
└───────────────────────────┬─────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────┐
│  src/db/collections.ts     ← single source of truth     │
│    createBrowserEventSourcedDB({ collections, sync, … })│
│    exports ensureDb, db                                 │
└───────────────────────────┬─────────────────────────────┘
                            │
          ┌─────────────────┴─────────────────┐
          ▼                                   ▼
   OPFS SQLite (local)                 your /api/sync
```

### Startup flow

```
mount → ensureDb()  [+ optional ensureAppSettings()]
         ↓
  db.collections.* ready
         ↓
  reads/writes → prepared outbox + row watermark
         ↓
  SyncRunner → db.startAutoSync() → push + pull + replay
  Sync now  → db.manualSync({ signal? })
```

**Built-in collections** (always present — do not register these ids):

- `db.collections.outbox` — local mutations waiting to upload
- `db.collections.inbox` — server events pulled to this device
- `db.collections.deadletter` — events the server refused permanently, or that ran out of retries
- `db.collections.syncmeta` — single row holding the pull cursor, backend identity, stable client ID, and durable sync preference
- `db.collections.rowversions` — per-row event ID and applied `globalSeq` watermark, always maintained for synced collections

A sixth reserved collection, `outboxjournal`, is hidden from `db.collections`. It
is the durable recovery journal for prepared outbox writes and compacted-chain
replacement. Do not register any of these six IDs as user collections.

Config knobs (`pullOverlap`, `retry`, …): [docs/usage.md](./docs/usage.md).

## Quick start

Copy the pattern below into `db/collections.ts` (or `data-access-layer/collections.ts` — the folder name does not matter), then wire `ensureDb()` in your app shell.

### 1. Domain types

One type per collection you will register. These are your row shapes in SQLite.

```typescript
type User = {
  id: string;
  name: string;
  email: string;
  createdAt: number;
};

type Todo = {
  id: string;
  userId: string;
  title: string;
  status: "pending" | "complete";
  createdAt: number;
  updatedAt: number;
};

type AppSettings = {
  id: string;
  theme: "light" | "dark";
  language: string;
};
```

### 2. Collection registry + typed DB handle

Use `defineCollections` once. It preserves literal keys and infers row types from
`getKey`, so the same object types both the runtime registry and `AppDb`.

```typescript
import { defineCollections, type EventSourcedDB } from "event-sourced-collection";

export const appCollections = defineCollections({
  users: { getKey: (user: User) => user.id },
  todos: {
    getKey: (todo: Todo) => todo.id,
    indexes: [
      { select: (todo: Todo) => todo.userId, name: "by-user" },
      { select: (todo: Todo) => todo.status, name: "by-status" },
    ],
  },
  settings: { getKey: (settings: AppSettings) => settings.id },
});

export type AppDb = EventSourcedDB<typeof appCollections>;
```

### 3. Sync transport

For a REST push/pull pair, use `createHttpTransport` instead of duplicating fetch
and error-handling code. It forwards the sync `AbortSignal` to `fetch` and accepts
static headers or a per-request header resolver.

```typescript
import { createHttpTransport } from "event-sourced-collection";

export const sync = createHttpTransport({
  push: "/api/sync/events",
  pull: "/api/sync/events",
  headers: () => ({ Authorization: `Bearer ${localStorage.getItem("accessToken") ?? ""}` }),
});
```

Use `pushEvents` / `pullEvents` handlers instead when you already have a typed RPC
client or need custom transport behavior.

### 4. Create the database (`collections.ts`)

`collections.ts` is the single source of truth for row types, sync transport,
collection definitions, indexes, and DB init. Import `db` in components for
reads/writes after startup. Call `ensureDb()` once at app mount before touching
collections.

`createBrowserEventSourcedDB` (from `event-sourced-collection/browser`) wires the
SQLite platform, registers collections, and returns a lazy singleton (`ensureDb`)
plus a `db` proxy you can import anywhere. **Collections are created here** — there
is no separate `createUsersCollection()` call.

The `modules` callback is where you import platform packages. Keeping those imports
in _your_ app (not inside the library) means you choose `@tanstack/react-db` vs
`@tanstack/db`, and SSR bundles stay clean because `modules` runs on first
`ensureDb()`.

```typescript
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";

export type User = { id: string; name: string; email: string; createdAt: number };
export type Todo = {
  id: string;
  userId: string;
  title: string;
  status: "pending" | "complete";
  createdAt: number;
  updatedAt: number;
};

// Domain preferences only. The engine owns and persists the sync preference.
export type AppSettings = {
  id: string;
  theme: "light" | "dark";
  language: string;
};

export const appCollections = defineCollections({
  users: { getKey: (user: User) => user.id },
  todos: {
    getKey: (todo: Todo) => todo.id,
    indexes: [
      { select: (todo: Todo) => todo.userId, name: "by-user" },
      { select: (todo: Todo) => todo.status, name: "by-status" },
      { select: (todo: Todo) => todo.title, name: "by-title" },
    ],
  },
  settings: { getKey: (settings: AppSettings) => settings.id },
});

export type AppDb = EventSourcedDB<typeof appCollections>;

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  debug: import.meta.env.DEV,
  collections: appCollections,
  sync,

  // Omit syncEnabled to reuse the durable engine preference. New databases start enabled.
  // Enable this only when your server implements the baseVersion conflict check.
  conflictDetection: true,

  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const {
      BrowserCollectionCoordinator,
      createBrowserWASQLitePersistence,
      openBrowserWASQLiteOPFSDatabase,
      persistedCollectionOptions,
    } = await import("@tanstack/browser-db-sqlite-persistence");

    return {
      openBrowserWASQLiteOPFSDatabase,
      createBrowserWASQLitePersistence,
      BrowserCollectionCoordinator,
      createCollection,
      persistedCollectionOptions,
    };
  },
});

export { db, ensureDb };
```

The handle is `{ ensureDb, db, close }`:

- `ensureDb()` — resolves `modules` + setup once (deduped). Throws outside a browser environment.
- `db` — proxy that forwards after `ensureDb()`; throws if used before init.
- `close()` — disposes the engine and SQLite platform; next `ensureDb()` re-initializes.

After setup you get `db.collections.users`, `db.collections.todos`,
`db.collections.settings`, and the built-in sync collections (see
[Project structure](#project-structure)).

#### Collection indexes

TanStack DB indexes are **opt-in**. Declare them on each collection in the `collections` registry — the package calls `collection.createIndex(select, { name?, indexType })` for you and keeps them registered across the collection lifecycle (including after SQLite hydration when the collection becomes `ready` again).

**Requirements**

- `indexType` is optional and defaults to `BasicIndex`. Import `BasicIndex` from `@tanstack/db` only when you want to show it explicitly or choose another supported index constructor.
- The `select` callback must return the **same field** you filter, join, or `orderBy` on in `useLiveQuery`.
- Use `name` when a collection has more than one index.

**Shape**

```typescript
import { defineCollections } from "event-sourced-collection";

type SavedMovieRef = { movieId: number; title: string; addedAt: number };

const collections = defineCollections({
  todos: {
    getKey: (todo: Todo) => todo.id,
    indexes: [
      { select: (todo: Todo) => todo.id, name: "by-id" },
      { select: (todo: Todo) => todo.userId, name: "by-user" },
      { select: (todo: Todo) => todo.status, name: "by-status" },
    ],
  },

  favorites: {
    getKey: (item: SavedMovieRef) => item.movieId,
    indexes: [{ select: (item: SavedMovieRef) => item.movieId, name: "by-movie-id" }],
  },

  settings: { getKey: (settings: AppSettings) => settings.id },
});
```

**Joins** — index the field on the **joined** collection (the right-hand side), not the driving collection:

```typescript
import { eq, useLiveQuery } from "@tanstack/react-db";
import { db } from "./collections";
import { moviesCollection } from "./movies-collection";

// favorites needs an index on movieId because the join is eq(movie.id, favorite.movieId)
const { data } = useLiveQuery((q) =>
  q
    .from({ movie: moviesCollection })
    .leftJoin({ favorite: db.collections.favorites }, ({ movie, favorite }) =>
      eq(movie.id, favorite.movieId),
    )
    .select(({ movie, favorite }) => ({ movie, isFavorite: favorite !== undefined })),
);
```

Without that index, TanStack DB logs a warning and falls back to loading the entire `favorites` collection for each join.

**Filters and sort** — match indexes to your queries:

| Query pattern                       | Index `select`          |
| ----------------------------------- | ----------------------- |
| `eq(todo.userId, userId)`           | `(todo) => todo.userId` |
| `eq(todo.status, "pending")`        | `(todo) => todo.status` |
| `orderBy(({ todo }) => todo.title)` | `(todo) => todo.title`  |

**Large collections** — by default every row is read into memory before `ensureDb()` resolves. Set `loading: "onDemand"` on a collection to read only the rows your queries ask for. An indexed `where` then decides how much is read. See [loading less at startup](./docs/usage.md#loading-less-at-startup-eventhistory-and-loading) for web and React Native examples and what changes for the app.

**What you do not need**

- Do not call `collection.createIndex()` yourself after `ensureDb()` when using this package — declare indexes in `collections` instead.
- Do not enable `autoIndex: 'eager'` for collections created here; declare explicit `indexes` (which default to `BasicIndex`).

**Debugging** — after `await ensureDb()`, check that indexes exist:

```typescript
db.collections.favorites.getIndexMetadata();
// non-empty array means indexes are registered
```

### 5. App settings (`app-settings.ts`)

Seed domain preferences such as theme and language. Do **not** mirror the sync
preference into this row: `db.setSyncEnabled()` already persists it in `syncmeta`,
and `subscribeSyncEnabled()` / `useDbSyncEnabled()` expose the same engine state.

```typescript
import type { AppDb, AppSettings } from "./collections";
import { ensureDb } from "./collections";

export const APP_SETTINGS_ID = "app";

const DEFAULT_APP_SETTINGS: AppSettings = {
  id: APP_SETTINGS_ID,
  theme: "dark",
  language: "en",
};

export async function ensureAppSettings(): Promise<AppDb> {
  const database = await ensureDb();
  if (!database.collections.settings.get(APP_SETTINGS_ID)) {
    await database.collections.settings.insert(DEFAULT_APP_SETTINGS).when("settled");
  }
  return database;
}
```

An explicit `syncEnabled` config value is useful for an app-level gate (for
example, authentication). Otherwise omit it so the durable device preference is
reused across reloads.

### 6. Wire the app shell

Call `ensureAppSettings()` once when the app mounts. Start automatic sync after
initialization and stop the controller on unmount:

```typescript
import { useEffect } from "react";
import { ensureAppSettings } from "./data-access-layer/app-settings";

export function SyncRunner() {
  useEffect(() => {
    let autoSync: ReturnType<AppDb["startAutoSync"]> | undefined;

    void ensureAppSettings().then((database) => {
      autoSync = database.startAutoSync({
        intervalMs: 60_000,
        debounceMs: 250,
        isOnline: () => navigator.onLine,
      });
    });

    return () => autoSync?.stop();
  }, []);

  return null;
}
```

`startAutoSync()` schedules an initial sync, coalesces outbox changes, retries
failed runs, and responds to reconnect/foreground events. It always respects the
engine's `syncEnabled` gate. Omit `intervalMs` for event/connectivity-driven sync
only.

For a scale-to-zero server, sync on fixed UTC slots instead so every device
wakes it in the same short window:

```typescript
database.startAutoSync({
  align: { everyMs: 15 * 60_000, jitterMs: 30_000 }, // :00, :15, :30, :45 UTC, spread over 30 s
  isOnline: () => navigator.onLine,
});
```

With `align`, pending changes, reconnects, foreground events and retries all wait
for the next slot (a server batch hold runs at the later of the two). The first
run, re-enabling sync, and `syncNow()` stay immediate. `intervalMs` is ignored.

Gate rendering on initialization, then read the engine preference with
`useDbSyncEnabled`:

```typescript
import { useEffect, useState } from "react";
import { useDbSyncEnabled } from "event-sourced-collection/react";
import type { AppDb } from "./data-access-layer/collections";
import { ensureAppSettings } from "./data-access-layer/app-settings";

function AppShell() {
  const [database, setDatabase] = useState<AppDb | null>(null);

  useEffect(() => {
    void ensureAppSettings().then(setDatabase);
  }, []);

  if (!database) return <Loading />;
  return <ReadyApp database={database} />;
}

function ReadyApp({ database }: { database: AppDb }) {
  const syncEnabled = useDbSyncEnabled(database);
  return (
    <>
      {!syncEnabled ? <OfflineBanner /> : null}
      <YourRoutes />
    </>
  );
}
```

Settings UI writes the engine preference directly. `setSyncEnabled` is async and
durable, so await it before reporting success:

```typescript
import { useDbSyncEnabled } from "event-sourced-collection/react";
import { db } from "@/data-access-layer/collections";

function SettingsPage() {
  const syncEnabled = useDbSyncEnabled(db);

  return (
    <Switch
      checked={syncEnabled}
      onCheckedChange={(checked) => void db.setSyncEnabled(checked)}
    />
  );
}
```

For a **Sync now** button, `useDbManualSync` reads the same preference and sync
status without a settings collection:

```typescript
import { useDbManualSync } from "event-sourced-collection/react";
import { db } from "@/data-access-layer/collections";

const { syncEnabled, syncing, syncMessage, runSync } = useDbManualSync({
  db,
  sync: () => db.manualSync(),
});
```

### 7. Write data

Use collections like normal TanStack DB. Mutations are logged to the event store automatically.

```typescript
import { db } from "./data-access-layer/collections";

const userId = crypto.randomUUID();

db.collections.users.insert({
  id: userId,
  name: "Alice",
  email: "alice@example.com",
  createdAt: Date.now(),
});

db.collections.todos.insert({
  id: crypto.randomUUID(),
  userId,
  title: "Buy groceries",
  status: "pending",
  createdAt: Date.now(),
  updatedAt: Date.now(),
});

db.collections.settings.insert({
  id: "app",
  theme: "dark",
  language: "en",
});

db.collections.todos.update("todo-id", (draft) => {
  draft.status = "complete";
  draft.updatedAt = Date.now();
});

db.collections.todos.delete("todo-id");
```

**Many rows** — pass an array instead of calling `insert` in a loop. Each call is its own set of disk writes. For a large import, use about 100 rows per call and wait for each one:

```typescript
for (let start = 0; start < importedTodos.length; start += 100) {
  const batch = importedTodos.slice(start, start + 100);
  await db.collections.todos.insert(batch).when("settled");
}
```

Larger calls are slower in the browser: above 128 rows, TanStack DB reads the whole collection again after the write.

For `settings`, use a fixed id (e.g. `"app"`) as a singleton row. Prefer `ensureAppSettings()` at startup instead of inserting manually:

```typescript
db.collections.settings.update("app", (draft) => {
  draft.theme = "light";
});
```

### 8. Read data

```typescript
import { useLiveQuery } from "@tanstack/react-db";
import { db } from "./data-access-layer/collections";

function TodoList() {
  const { data: todos = [] } = useLiveQuery((q) =>
    q.from({ todo: db.collections.todos }),
  );

  const { data: users = [] } = useLiveQuery((q) =>
    q.from({ user: db.collections.users }),
  );

  const { data: settings = [] } = useLiveQuery((q) =>
    q.from({ setting: db.collections.settings }),
  );

  return (
    <ul>
      {todos.map((todo) => (
        <li key={todo.id}>
          {todo.title} — {users.find((u) => u.id === todo.userId)?.name}
        </li>
      ))}
    </ul>
  );
}
```

### 9. Sync

Prefer the controller from step 6 for background sync. For an explicit call, pass
an `AbortSignal` when the caller can be cancelled:

```typescript
import { ensureDb } from "./data-access-layer/collections";

const database = await ensureDb();
const controller = new AbortController();

await database.sync({ signal: controller.signal });
// Or: await database.manualSync({ signal: controller.signal });

controller.abort();
```

`sync()` skips push/pull while `syncEnabled` is false. `manualSync()` still replays
unresolved inbox rows locally while sync is disabled. Custom transports receive
the signal as their optional second argument and should forward it to any I/O.

### 10. Sync from a Web Worker (keep the UI thread free)

Browser SQLite I/O is already off the main thread: `@tanstack/browser-db-sqlite-persistence` opens OPFS inside a dedicated worker. What can still hitch React is your **sync transport** — `JSON.stringify` / `JSON.parse` on large outbox/inbox batches, plus waiting on `fetch` callbacks that resume on the main thread.

The practical pattern: keep the event-sourced DB on the main thread (so `useLiveQuery` stays reactive), and move **only** `push` / `pull` network + JSON work into a Dedicated Worker via a `SyncTransport`.

Copy-paste reference: [`examples/web-worker-sync/`](./examples/web-worker-sync/).

**`sync.worker.ts`** — runs fetch + JSON off the UI thread:

```typescript
/// <reference lib="webworker" />
import type { OutboundEvent, PullResponse, PushResponse } from "event-sourced-collection";

type PushMsg = {
  id: string;
  type: "push";
  url: string;
  headers: Record<string, string>;
  events: ReadonlyArray<OutboundEvent>;
};

type PullMsg = {
  id: string;
  type: "pull";
  url: string;
  headers: Record<string, string>;
  since: number;
};

type Request = PushMsg | PullMsg;
type Success = { id: string; ok: true; result: PushResponse | PullResponse };
type Failure = { id: string; ok: false; error: string };

self.onmessage = async (event: MessageEvent<Request>) => {
  const msg = event.data;

  try {
    if (msg.type === "push") {
      const response = await fetch(msg.url, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...msg.headers },
        body: JSON.stringify(msg.events),
      });
      if (!response.ok) {
        throw new Error(`Push failed with HTTP ${response.status}`);
      }
      const result = (await response.json()) as PushResponse;
      const reply: Success = { id: msg.id, ok: true, result };
      self.postMessage(reply);
      return;
    }

    const pullUrl = new URL(msg.url, self.location.origin);
    pullUrl.searchParams.set("since", String(msg.since));

    const response = await fetch(pullUrl, {
      headers: { Accept: "application/json", ...msg.headers },
    });
    if (!response.ok) {
      throw new Error(`Pull failed with HTTP ${response.status}`);
    }

    const result = (await response.json()) as PullResponse;
    const reply: Success = { id: msg.id, ok: true, result };
    self.postMessage(reply);
  } catch (error) {
    const reply: Failure = {
      id: msg.id,
      ok: false,
      error: error instanceof Error ? error.message : "Sync worker error",
    };
    self.postMessage(reply);
  }
};

export {};
```

**Main-thread transport** — import the package helper from
`event-sourced-collection/worker`; it owns request correlation, optional timeouts,
and disposal:

```typescript
import { createWorkerSyncTransport } from "event-sourced-collection/worker";
```

**Wire it in `collections.ts`** (Vite / modern bundlers):

```typescript
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import { createWorkerSyncTransport } from "event-sourced-collection/worker";

const syncWorker = new Worker(new URL("./sync.worker.ts", import.meta.url), {
  type: "module",
});

const sync = createWorkerSyncTransport({
  worker: syncWorker,
  pushUrl: "/api/sync/events",
  pullUrl: "/api/sync/events",
  timeoutMs: 30_000,
  getHeaders: () => ({
    Authorization: `Bearer ${localStorage.getItem("accessToken") ?? ""}`,
  }),
});

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections: {/* ... */},
  sync, // worker-backed transport instead of inline pushEvents/pullEvents
  modules: async () => {
    /* same platform imports as before */
  },
});

// During app teardown:
// sync.dispose();
// syncWorker.terminate();
```

Call sync the same way as before — `db.sync({ signal })`, `db.manualSync({ signal })`,
or `useDbManualSync({ db, sync: () => db.manualSync() })`. The worker only owns the
HTTP round-trip; outbox confirmations and inbox replay still apply on the
main-thread DB so live queries update immediately. The engine signal cancels queued
work and is passed to the transport as context; this example's worker protocol does
not forward it into the worker's `fetch`, so add a cancellation message if that is
required.

**What this does / does not move**

| Work                                           | Where it runs                            |
| ---------------------------------------------- | ---------------------------------------- |
| SQLite / OPFS                                  | TanStack's OPFS worker (already)         |
| `fetch` + JSON encode/decode                   | Your Dedicated Worker (this example)     |
| Outbox → confirmed / inbox → `acceptMutations` | Main thread (keeps collections reactive) |

If inbox replay of huge batches still janks the UI, chunk work with `scheduler.yield()` (or similar) around your own UI updates — do **not** open a second OPFS writer from another worker against the same database file.

## Inspecting sync state

### `getSyncStatus()` / `subscribeSyncStatus()`

For the common "am I synced?" question, use the built-in status rather than querying the log yourself:

```typescript
const database = await ensureDb();

database.getSyncStatus();
// {
//   isSyncing: false, isSynced: false, pendingCount: 3, failedCount: 1,
//   deadLetterCount: 0, pullCursor: 128, backendId: "…",
//   lastSyncAt: 1730000000000, lastError: null
// }

const unsubscribe = database.subscribeSyncStatus((status) => {
  setBadge(status.pendingCount);
});
```

The listener fires immediately with the current status, then on every outbox, dead-letter, or sync-metadata change.

### Querying the log directly

`outbox`, `inbox`, and `deadletter` are ordinary queryable collections.

Query them with `useLiveQuery` or `queryOnce`, as below. With `eventHistory: "onDemand"`, `state`, `get()` and `size` leave out finished events that are not in memory.

- **outbox** — `sync: false` until the event has been pushed successfully. `sync: true` means the server accepted it (and assigned a `globalSeq`). New writes begin as `syncStatus: "prepared"`: the outbox row is durable, but it is not eligible for push until the domain mutation commits or startup recovery confirms the row state. Recoverable rows become `"pending"`; retryable failures become `"failed"`; confirmations become `"synced"`. Rows also carry `attemptCount`, `lastAttemptAt`, `nextAttemptAt` (when a retry is scheduled), `lastError`, `lastErrorCode`, and `retryable`, plus `clientId`, `txId` (shared by every event from one transaction), `schemaVersion`, `baseVersion`, and `previous` (row state before the mutation, `null` for inserts).
- **inbox** — `sync: false` until the event has been resolved. `sync: true` means resolved: either applied to the relevant collection, or deliberately skipped. Skipped rows carry `skipped: true` and a human-readable `skipReason`.
- **deadletter** — events that will never be retried automatically. Each row records a `direction` (`outbound` for events this device authored, `inbound` for events pulled from the server), a `reason` (`rejected`, `maxAttemptsExceeded`, `conflict`, `replayFailed`, or `manual`), the `message` and `code`, and the `attemptCount` it died at.

```typescript
import { useLiveQuery } from "@tanstack/react-db";
import { eq } from "@tanstack/db";
import { db } from "./data-access-layer/collections";

function SyncStatus() {
  const { data: unpushed = [] } = useLiveQuery((q) =>
    q.from({ e: db.collections.outbox }).where(({ e }) => eq(e.sync, false)),
  );

  const { data: rejected = [] } = useLiveQuery((q) =>
    q.from({ e: db.collections.deadletter }),
  );

  return (
    <p>
      {unpushed.length} pending upload · {rejected.length} rejected
    </p>
  );
}
```

### Dead-letter queue

Events land here from both directions, so that a single event nothing can be done with never blocks the ones queued behind it.

- **Outbound** (`direction: "outbound"`) — the server rejected it as non-retryable, it exhausted `retry.maxAttempts`, or it lost a conflict check. It leaves the outbox at that point.
- **Inbound** (`direction: "inbound"`, `reason: "replayFailed"`) — applying a pulled event to its collection kept throwing, for instance because it violates a local constraint. The event is retried on `retry.maxAttempts` separate syncs first; only then is it parked and the pull cursor allowed to move past it.

```typescript
await database.retryDeadLetter(); // retry all current dead letters
await database.retryDeadLetter(eventId); // retry one
await database.discardDeadLetter(eventId); // drop it permanently
```

`retryDeadLetter` pushes outbound events directly to the transport without
requeueing the outbox; inbound events return to the inbox and are replayed
immediately. Superseded outbound entries are discarded rather than pushed over
newer row state.

Surface these in your UI — outbound rows are user work that will otherwise be silently lost, and inbound rows are remote changes this device is missing.

### Pruning the log

The outbox and inbox grow forever unless you compact them. The pull cursor lives in `syncmeta`, not in the inbox, so pruning is safe:

```typescript
// Drop confirmed outbox rows and resolved inbox rows older than a week.
await database.pruneSyncedEvents({ olderThanMs: 7 * 24 * 60 * 60 * 1000 });
```

Only rows with `sync: true` are eligible, so nothing pending is ever discarded. `keepLast` retains the most recent N eligible rows if you want a debugging window. Pruning the log does not touch replayed collection state.

## How it works

| Step                 | What happens                                                                                                     |
| -------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Register collections | `collections: { users, todos, settings }` in `createBrowserEventSourcedDB` (or low-level `createEventSourcedDB`) |
| Access them          | `db.collections.users`, etc.                                                                                     |
| Write data           | `.insert()`, `.update()`, `.delete()`                                                                            |
| Log mutations        | Each write appends a recoverable `prepared` row to `db.collections.outbox` (`sync: false`)                       |
| Read data            | `useLiveQuery` against those collections                                                                         |
| Sync                 | `await db.sync()` pushes the outbox and pulls into the inbox                                                     |

On push, confirmed outbox rows flip to `sync: true` with their server `globalSeq`, and the row watermark is advanced through the replay path. Rejections are either scheduled for retry with exponential backoff or moved to `deadletter`. On pull, new server events are written to `inbox` (`sync: false`), replayed into the target collection via `acceptMutations`, then flipped to `sync: true`. A replay that throws is retried on later syncs and eventually dead-lettered, so it cannot wedge the events behind it. Local-origin echoes are recorded as resolved (unless `recordLocalEchoes: false`) or skipped only when the row watermark proves they are already materialized; a newer local echo can still replay after a concurrent remote edit. The pull cursor, this device's `clientId`, and its sync preference are persisted in the `syncmeta` row.

Overlapping `sync()` / `manualSync()` calls are serialized internally, so firing sync from a reactive effect on every outbox insert cannot push the same pending events twice. In the browser, a Web Lock additionally elects one tab to sync at a time; the others return `{ deferred: true }` immediately rather than duplicating the work.

Pushes are chunked at `pushBatchSize` (default 20, clamped to 1–100), optionally capped by `maxPushBytes`, and each batch's outcome is persisted before the next is sent. Batches never split a `txId` — the server is asked to commit each transaction atomically. A single transaction larger than `pushBatchSize` is sent whole; one larger than `maxPushBytes` is dead-lettered with `PAYLOAD_TOO_LARGE` rather than sent.

Step by step:

1. User mutates `db.collections.todos` → recoverable **prepared** row appended to local **outbox** (`sync: false`).
2. `manualSync()` or background hook pushes outbox → `POST /api/sync/events`.
3. Server assigns `globalSeq` → outbox rows flip to `sync: true`.
4. Pull fetches newer events → `GET /api/sync/events?since=<cursor>`.
5. Remote events land in **inbox**, replay into collections, flip to `sync: true`.

## Architecture Deep Dive

This section explains the internals — how the package wraps TanStack DB, how the event-sourcing pipeline works end-to-end, and why it exists.

### Relationship to TanStack DB Persistence

TanStack DB's persistence layer gives you three primitives:

- `createCollection()` — a reactive in-memory collection
- `persistedCollectionOptions()` — wires a collection to SQLite so data survives reloads
- `PersistedCollectionPersistence` — the SQLite persistence instance (OPFS, React Native, Node)

That is **storage**, not **sync**. Out of the box you get durable local state but no event log, no outbox, no push/pull, no conflict detection, and no dead-letter handling.

This package wraps those three primitives by **injecting them** into its factory rather than importing them directly:

```typescript
const db = await createEventSourcedDB({
  persistence: platform.persistence, // SQLiteDriver
  createCollection: modules.createCollection, // from @tanstack/db
  persistedCollectionOptions: modules.persistedCollectionOptions, // from platform package
  collections: { todos: { getKey: (t) => t.id } },
  sync: { push: "/api/events", pull: "/api/events" },
});
```

Platform adapters (`createBrowserEventSourcedDB`, `createNodeEventSourcedDB`, `createReactNativeEventSourcedDB`) supply these automatically via `modules`. The core library never imports platform code, keeping it tree-shakeable and testable.

### What This Adds Over Default TanStack DB Persistence

| Concern                   | TanStack DB default                                | event-sourced-collection                                                                                            |
| ------------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| Local persistence         | SQLite (you configure per collection)              | Same, wired automatically for all declared collections                                                              |
| Event log                 | None — mutations applied directly                  | Every mutation captured as a durable outbox event                                                                   |
| Sync                      | Bring your own (Electric, PowerSync, etc.) or none | Built-in push/pull with configurable transport                                                                      |
| Offline support           | Data survives reload, but no sync queue            | Full outbox queue — mutations accumulate offline and push when connectivity returns                                 |
| Conflict detection        | None                                               | Optional `baseVersion` stamping + server-side `CONFLICT` rejection                                                  |
| Dead-letter queue         | None                                               | Events that can't make progress are parked with full diagnostics                                                    |
| Schema evolution          | None                                               | `eventSchemaVersion` + `upcastEvent` migrator for on-the-wire format changes                                        |
| Cross-tab coordination    | None by default                                    | Web Locks prevent concurrent syncs                                                                                  |
| Backend identity tracking | Not handled                                        | Detects backend swaps and can authoritatively rebuild the local replica from the replacement backend                |
| Lifecycle hooks           | `onInsert`/`onUpdate`/`onDelete`                   | Full lifecycle: `onReady`, `onSyncStart`, `onSyncComplete`, `onEventPushed`, `onEventApplied`, `onDeadLetter`, etc. |
| Retry semantics           | None                                               | Configurable exponential backoff with transaction-aware batching                                                    |
| Observability             | None                                               | Structured logger + `SyncStatus` subscription (`isSyncing`, `pendingCount`, etc.)                                   |

The short version: TanStack DB persistence gives you "data survives a page reload." This package gives you "data syncs reliably across devices even when the network is flaky."

### The Event-Sourcing Pattern

Every local mutation becomes a **durable, replayable event**. The system never "just writes a row" — it appends an event that describes the mutation, and that event is the source of truth for sync.

```
┌─────────────────────────────────────────────────────────────┐
│  Your app: db.collections.todos.insert(...)                 │
└───────────────────────────┬─────────────────────────────────┘
                            │ onInsert hook fires
                            ▼
┌───────────────────────────────────────────────────────────┐
│  outbox.insert(OutboxEntry) — event persisted in SQLite   │
└───────────────────────────┬───────────────────────────────┘
                            │ sync() called (timer / manual)
                            ▼
┌────────────────────────────────────────────────────────────┐
│  Push: batch by txId → transport.push(events) → server    │
│  ← server returns { confirmed, failed }                   │
│  → mark synced / backoff / dead-letter                    │
└───────────────────────────┬────────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────────┐
│  Pull: transport.pull(cursor) → ServerEvent[]             │
│  → skip local-origin → insert inbox → replay             │
└───────────────────────────┬────────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────────┐
│  Replay: upcast → collection.utils.acceptMutations()      │
│  → row version recorded → inbox resolved → cursor advance │
└────────────────────────────────────────────────────────────┘
```

### Reserved Internal Collections

Six internal collections live alongside your user collections in the same SQLite
database:

| Collection      | Purpose                                                                               |
| --------------- | ------------------------------------------------------------------------------------- |
| `outbox`        | Local mutations waiting to be pushed upstream                                         |
| `inbox`         | Remote events pulled from the server, awaiting or after replay                        |
| `deadletter`    | Events that permanently failed (rejected, max retries, conflicts, replay failures)    |
| `syncmeta`      | Pull cursor, backend identity, stable client ID, and durable sync preference          |
| `rowversions`   | Per-row event ID and applied `globalSeq` watermark; always maintained for synced rows |
| `outboxjournal` | Hidden write-ahead journal for prepared writes and compacted outbox-chain replacement |

All six use the same `persistedCollectionOptions` → SQLite pipeline as your user
collections. The factory creates them; never register these IDs yourself. The five
public inspection collections are exposed on `db.collections`; `outboxjournal` is
intentionally hidden.

### Mutation Capture (the Write Path)

When you call `.insert()`, `.update()`, or `.delete()` on a user collection, the `persistedCollectionOptions` call was wired with `onInsert`/`onUpdate`/`onDelete` hooks. These hooks:

1. Generate a `uuidv7`-based `eventId` and a `txId` (shared across all mutations in one transaction)
2. Capture the full row payload, the previous state (for updates/deletes), `clientId`, `schemaVersion`, and the current row watermark as `baseVersion`
3. Insert an `OutboxEntry` with `sync: false, syncStatus: "prepared", attemptCount: 0`
4. Record the new event ID in `rowversions` for every synced collection, regardless of `conflictDetection`
5. After the domain mutation commits, recovery/confirmation makes the event `"pending"` and eligible for push

The mutation is applied to the local collection immediately (optimistic), and the event is durably persisted in SQLite — even if the app crashes before sync. If the process stops between the outbox write and the domain write, startup recovery uses the hidden `outboxjournal` and materialized row state to finish or roll back the prepared transaction. Prepared rows are never pushed blindly.

### Push Pipeline (Outbox → Server)

The push pipeline (`src/internal/push.ts`) runs during `sync()` or `manualSync()`:

1. **Filter due events** — only events where `sync === false`, the backoff window has passed (`nextAttemptAt <= now`), and it's marked retryable (or never attempted)
2. **Batch by transaction** — events sharing a `txId` are never split across requests. A single transaction larger than `pushBatchSize` is sent whole
3. **Send the batch** — calls `transport.push(events)`
4. **Handle confirmations** — marks each confirmed event `sync: true, syncStatus: "synced"` with the assigned `globalSeq`
5. **Handle failures** — routes each failure through the retry/dead-letter decision (see below)
6. **Persist between batches** — each batch's outcome is saved before the next is sent, so a connection drop doesn't lose progress

### Pull Pipeline (Server → Inbox → Replay)

The pull pipeline (`src/internal/pull.ts`) runs after push:

1. **Read the cursor** from `syncmeta`, rewound by `pullOverlap`
2. **Fetch pages** until `hasMore === false` or `maxPullPages` is reached (default 1000; exhaustion throws exported `PullPageLimitError`)
3. **Check backend identity** — detects wiped/swapped databases via `backendId`, on every page. With the default `backendMismatch: "fail"` it is also checked with one small pull before anything is pushed
4. **For each event:**
   - Skip local-origin echoes only when the row watermark proves they are already applied
   - Skip events older than the row watermark or already resolved in inbox
   - Insert into inbox if new
   - **Replay** into the target collection via `acceptMutations()`
   - Advance the row watermark, mark the inbox row resolved, and advance the cursor

### Replay (Applying Remote Events)

The replay engine (`src/internal/replay.ts`) applies pulled events into user collections. A payload is the whole row, so replay replaces the stored row. An optional field that was removed on one device is removed on the others too:

1. **Validates** the target collection exists and isn't reserved
2. **Upcasts** events from older `schemaVersion` via the optional `upcastEvent` function
3. **Calls `collection.utils.acceptMutations()`** — TanStack DB's internal API that applies mutations _without_ triggering the collection's `onInsert`/`onUpdate`/`onDelete` hooks. This is the critical piece: remote events enter the collection without echoing back into the outbox
4. **Records the row version and applied `globalSeq` watermark** for every synced collection
5. **On failure**: increments attempt count; after `maxReplayAttempts`, dead-letters the event so the cursor can advance past it

### How Local Events Don't Echo Back

Your events _are_ pulled back from the server — the server doesn't filter them. The
client recognizes a local origin by `outbox.has(event.eventId)` or
`event.clientId === clientId`, including after the outbox has been pruned.

Local origin is now only a bookkeeping shortcut. An echo is marked resolved without
replay (or omitted with `recordLocalEchoes: false`) **only when the row's applied
`globalSeq` watermark already covers it**. Otherwise it goes through normal replay.
That distinction lets the device whose event landed later apply its own final echo
after a concurrent remote edit, so same-row replicas converge on server order.

### Cursor Overlap (Guarding Against Out-of-Order Sequences)

The pull cursor is a `globalSeq` number — the highest sequence position the client has processed. The problem: databases like Postgres with `BIGSERIAL` allocate sequence numbers _before_ a transaction commits. Two concurrent inserts can take sequences 100 and 101 and commit in reverse order. A client that pulls in that window sees 101, advances past 100, and **misses event 100 forever**.

The `pullOverlap` setting rewinds the cursor before each pull:

```typescript
let cursor = Math.max(0, readPullCursor(syncmeta, inbox) - pullOverlap);
```

With `pullOverlap: 5` and a saved cursor of 101, the client asks for events since 96. Events 97–101 are re-received but are idempotent no-ops (already resolved in the inbox or covered by a row watermark). The cost is a few extra skipped events per pull; the benefit is a narrower window for late-committing events, not a substitute for correct server sequencing.

Prefer fixing this server-side (advisory locks, `xmin` ceiling) and use overlap as belt-and-suspenders. See the [Server contract](#server-contract) section.

### Retry Budget and Dead-Letter Conditions

The retry budget is stored **directly on the outbox/inbox entry itself**, persisted in SQLite. Each `OutboxEntry` carries:

```typescript
{
  attemptCount: number; // how many times we've tried
  lastAttemptAt: number | null;
  nextAttemptAt: number | null; // earliest time this may be retried (backoff)
  lastError: string | null;
  lastErrorCode: string | null;
  retryable: boolean | null;
  syncStatus: "pending" | "synced" | "failed";
}
```

The backoff schedule doubles from `baseDelayMs` (default 1s) each attempt, capped at `maxDelayMs` (default 5min):

```typescript
delay = (baseDelayMs * 2) ^ (attemptCount - 1); // capped at maxDelayMs
```

Because `attemptCount` is persisted in SQLite, the budget survives page reloads, app restarts, and tab switches.

An event is dead-lettered under three conditions:

| Condition                      | Trigger                                                                 | Dead-letter reason                                   |
| ------------------------------ | ----------------------------------------------------------------------- | ---------------------------------------------------- |
| Non-retryable server rejection | Server returns `retryable !== true`                                     | `"rejected"` (or `"conflict"` if code is `CONFLICT`) |
| Retry budget exhausted         | `attemptCount >= maxAttempts` after a retryable failure                 | `"maxAttemptsExceeded"`                              |
| Inbound replay failure         | Remote event's `acceptMutations` keeps throwing for `maxAttempts` syncs | `"replayFailed"`                                     |

Non-retryable rejections are dead-lettered immediately — no retry budget is spent. One rejection = dead letter. This prevents wasting attempts on events the server will never accept.

### Row Watermarks and Conflict Detection

`rowversions` is always maintained for synced collections. Each entry stores:

- `version`: the event ID the row currently shows
- `globalSeq`: that event's place in the server's order, or `null` while it is an unconfirmed local edit
- `appliedGlobalSeq`: the highest server sequence the row already contains. A local edit keeps it

Push confirmation and remote replay advance the watermark. Replay ignores events at
or below `appliedGlobalSeq`, which makes replay order-independent and fixes same-row
concurrent-edit convergence. Because a local edit keeps the value, the echo of an
older edit never covers a newer one that is still waiting to be pushed.

`conflictDetection` controls only what goes on the wire:

- **Off (default):** `baseVersion` is still captured locally for recovery, but push sends `baseVersion: null`. The server accepts writes in arrival order (last write wins).
- **On:** push sends the captured `baseVersion`. Servers **SHOULD** reject a write whose base is stale with `code: "CONFLICT"` and `retryable: false`.

On a rejection of any kind, the event moves to `deadletter`. If the rejected event is
still the row head, the client restores the previous watermark so later writes do
not use a server-rejected event ID as their base. A newer local mutation prevents
that rollback from clobbering its watermark. Edits that were already queued behind the
rejected event move to the version before it, also when that push has more to send.

This is detection, not field-level merge or automatic rebase. Conflict resolution
UI — showing both versions, rebasing, retrying, or discarding — belongs to your
application. Row watermarks and convergence work whether or not conflict detection
is enabled.

### Sync Transport Normalization

The sync layer (`src/sync.ts`) normalizes three configuration styles into a unified `{ push, pull }` interface:

1. **`createHttpTransport`** — `{ push: "/api/events", pull: "/api/events" }` — explicit, reusable HTTP transport with header resolution and signal forwarding
2. **URL strings / mixed handlers** — `{ pushUrl, pullUrl, headers }` or `{ pushEvents, pullEvents }` — normalized by the factory
3. **Raw `SyncTransport`** — `{ push: fn, pull: fn }` — lowest-level, functions-only; handlers receive optional `{ signal }` context

You can mix-and-match (e.g. `pushEvents` function + `pullUrl` string). Functions take precedence over URLs when both are set for the same direction. If neither push nor pull is configured, the DB is fully offline (mutations still accumulate in the outbox).

### Platform Adapters

Platform adapters handle the platform-specific wiring so the core stays portable:

**Browser** (`src/platforms/browser-event-sourced-db.ts`):

- Lazy-loads WASM SQLite via the `modules()` callback (keeps it off the critical path)
- Sets up OPFS persistence + collection coordinator for multi-tab support
- Installs Web Locks so only one tab syncs at a time
- Returns a `{ db, ensureDb, close }` lazy singleton with a Proxy that throws before initialization

**React Native** (`src/platforms/react-native-event-sourced-db.ts`):

- Same pattern but with React Native SQLite driver
- No Web Locks (single-process environment)

The `modules` object or callback is yours — you decide which version of `createCollection` (plain `@tanstack/db` vs `@tanstack/react-db`) and which persistence package to import. This keeps SSR bundles clean and lets you control code-splitting. Browser, Node, and React Native helpers all use `modules` and forward shared options including `sendPrevious` and `compactOnWrite`.

## Server contract

Push, pull, the Postgres schema, the `BIGSERIAL` gap, and compaction are one document: [docs/sync.md](./docs/sync.md).

Wire the reference handlers:

```typescript
import { Pool } from "pg";
import { pushEvents, pullEvents } from "./examples/postgres-sync-server/handlers";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

const sync = {
  pushEvents: (events) => pushEvents(pool, events),
  pullEvents: ({ since }) => pullEvents(pool, since),
};
```

## Simulate another device

POST a fake event directly to your sync server to mimic a push from another client. Use a unique `eventId` — it must not already exist in the receiving device's local outbox.

```bash
curl -X POST http://localhost:3000/api/sync/events \
  -H "Content-Type: application/json" \
  -d '[{
    "eventId": "019c0000-0000-7000-8000-remote-demo",
    "collectionId": "todos",
    "type": "insert",
    "key": "remote-todo-demo",
    "payload": {
      "id": "remote-todo-demo",
      "userId": "remote-user",
      "title": "From another device",
      "status": "pending",
      "createdAt": 1730000000000,
      "updatedAt": 1730000000000
    },
    "txId": "remote-demo-tx",
    "clientId": "remote-demo-client",
    "schemaVersion": 1,
    "baseVersion": null,
    "timestamp": 1730000000000
  }]'
```

Then call `manualSync()` or `db.sync()` on the client. The event appears in inbox and the todo is replayed locally.

Check server state:

```bash
curl "http://localhost:3000/api/sync/events?since=0"
```

## Sync Options

You can run fully offline by omitting `sync`. In that mode local mutations still append to `outbox`, and `sync()` is a no-op.

Use typed functions when your app already has RPC/server-function clients:

```typescript
import type { PullResponse, PushResponse } from "event-sourced-collection";

const sync = {
  pushEvents: async (events): Promise<PushResponse> => {
    return typedRpc.events.push({ events });
  },
  pullEvents: async ({ since }): Promise<PullResponse> => {
    return typedRpc.events.pull({ since });
  },
};

const db = await createEventSourcedDB({ sync /* ... */ });
```

Use `createHttpTransport` for a reusable HTTP adapter:

```typescript
import { createHttpTransport } from "event-sourced-collection";

const sync = createHttpTransport({
  push: "/api/events",
  pull: "/api/events",
  headers: () => ({ Authorization: `Bearer ${getAccessToken()}` }),
});

const db = await createEventSourcedDB({ sync /* ... */ });
```

You can provide only `pushEvents`/`pushUrl` for upload-only sync or only `pullEvents`/`pullUrl` for download-only sync. If both a function and URL are provided for the same direction, the function is used.

### Reliability options

| Option                 | Default                                      | What it does                                                                                                                                                                                                                                                                                                                                                                                                      |
| ---------------------- | -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `clientId`             | generated once, then persisted in `syncmeta` | Stamped on every outgoing event and used to recognize local echoes. The default is already stable across reloads; do not add `localStorage` unless you intentionally need a different identity, such as cloned databases.                                                                                                                                                                                         |
| `unknownEventHandling` | `"skip"`                                     | What to do with a pulled event for a collection this build does not know. `"skip"` records it in the inbox with a `skipReason` and keeps draining later events. `"fail"` stops the pull so it is retried next sync.                                                                                                                                                                                               |
| `pullOverlap`          | `0`                                          | Rewinds the pull cursor by N sequence numbers each sync. Narrows the window for events that committed out of sequence order on servers using `BIGSERIAL`; it does not replace correct server sequencing.                                                                                                                                                                                                          |
| `retry`                | 8 attempts, 1s base, 5min cap                | Backoff schedule for pushes the server marked `retryable`. Doubles each attempt up to `maxDelayMs`; after `maxAttempts` the event is dead-lettered. `maxAttempts` also bounds how many times a pulled event may fail to replay before it is dead-lettered.                                                                                                                                                        |
| `pushBatchSize`        | `20` (clamped to 1–100)                      | Soft max events per push request. Batches never split a `txId`; a single larger transaction is sent whole. Each batch is persisted before the next is sent.                                                                                                                                                                                                                                                       |
| `maxPushBytes`         | unset (`null`)                               | Optional JSON body cap. Batches close before exceeding it; an oversized single event/transaction is dead-lettered with `PAYLOAD_TOO_LARGE`. HTTP 413 responses halve the batch down to single events.                                                                                                                                                                                                             |
| `syncPreset`           | `"default"`                                  | Starting push limits for `"default"`, `"serverless"`, or `"vercel"`; explicit `pushBatchSize` / `maxPushBytes` override the preset.                                                                                                                                                                                                                                                                               |
| `backendMismatch`      | `"fail"`                                     | What to do when the server is not the one this device last synced with. `"fail"` stops with `BackendMismatchError` before anything is sent, applied or deleted; unsynced changes stay queued. `"resetCursor"` rebuilds the local copy from the new server and uploads retained outbox history, but rows only the old server had disappear from this device. `"ignore"` keeps the old cursor. See `docs/usage.md`. |
| `eventSchemaVersion`   | `1`                                          | Stamped on every authored event. Bump it when a payload shape changes.                                                                                                                                                                                                                                                                                                                                            |
| `upcastEvent`          | none                                         | Migrates an event whose `schemaVersion` differs from the current one before it is replayed. Return `null` to skip the event. Without an upcaster, older events are applied as-is and _newer_ ones are refused.                                                                                                                                                                                                    |
| `compactOnWrite`       | `true`                                       | Folds an unsynced insert/update chain for a row into one full-row event before push. Forwarded by every platform helper. Set `false` to retain each edit and call `db.compact()` later.                                                                                                                                                                                                                           |
| `eventHistory`         | `"all"`                                      | `"onDemand"` keeps finished events and row watermarks on disk instead of loading them at startup. Opening no longer slows down with history. See [loading less at startup](./docs/usage.md#loading-less-at-startup-eventhistory-and-loading).                                                                                                                                                                     |
| `sendPrevious`         | `false`                                      | Includes the locally stored pre-image on outbound events. Forwarded by every platform helper. Sync, replay, and compaction do not require it.                                                                                                                                                                                                                                                                     |
| `recordLocalEchoes`    | `true`                                       | Records already-applied local-origin echoes as resolved inbox rows. Set `false` to advance the cursor without those rows; replay/watermark behavior is unchanged.                                                                                                                                                                                                                                                 |
| `conflictDetection`    | `false`                                      | Sends the always-captured row `baseVersion` so the server can reject stale writes with `CONFLICT`. It does not control watermark maintenance or same-row convergence.                                                                                                                                                                                                                                             |
| `lock`                 | Web Locks in the browser helper              | Elects a single syncing context. Other contexts get `{ deferred: true }`. Pass `lock: null` to `createBrowserEventSourcedDB` to opt out.                                                                                                                                                                                                                                                                          |
| `hooks`                | none                                         | Lifecycle observation points — see [Lifecycle hooks](#lifecycle-hooks).                                                                                                                                                                                                                                                                                                                                           |

```typescript
const db = await createEventSourcedDB({
  unknownEventHandling: "skip",
  pullOverlap: 5,
  maxPullPages: 1000,
  retry: { maxAttempts: 10, baseDelayMs: 2_000 },
  pushBatchSize: 20,
  maxPushBytes: 1_000_000,
  backendMismatch: "fail",
  /* ... */
});
```

Prefer `"skip"` unless you would rather stall than diverge: `"fail"` means one
unrecognized event blocks every later event until the client is upgraded.

### Evolving event payloads

Bump `eventSchemaVersion` when a payload shape changes, and provide `upcastEvent` so devices that were offline through the change can still replay old events:

```typescript
const db = await createEventSourcedDB({
  eventSchemaVersion: 2,
  upcastEvent: (event) => {
    if (event.schemaVersion >= 2) return event;

    // v1 stored `completed: 0 | 1`; v2 uses `done: boolean`.
    return {
      ...event,
      payload: { ...event.payload, done: Boolean(event.payload.completed) },
      schemaVersion: 2,
    };
  },
  /* ... */
});
```

An event authored by a _newer_ version than this build supports is refused rather than guessed at, and follows `unknownEventHandling`.

### Lifecycle hooks

`hooks` gives you observation points around the event lifecycle — useful for telemetry, toasts, and debugging. Every hook is optional and fire-and-forget: one that throws is logged and swallowed, so it can never fail a sync.

| Hook                | Fired when                                                        |
| ------------------- | ----------------------------------------------------------------- |
| `onReady`           | Once, after collections preload and startup replay finishes       |
| `onMutation`        | A local mutation is appended to the outbox                        |
| `onSyncStart`       | A `sync()` or `manualSync()` begins (after the lock is acquired)  |
| `onSyncComplete`    | That sync finishes, with the full result                          |
| `onSyncError`       | A phase fails, with `phase: "push" \| "pull" \| "replay"`         |
| `onEventPushed`     | The server confirms an outbound event and assigns its `globalSeq` |
| `onEventApplied`    | A remote event is replayed into a collection                      |
| `onEventSkipped`    | An event is durably recorded but deliberately not applied         |
| `onDeadLetter`      | An event moves to the dead-letter queue                           |
| `onBackendMismatch` | The server reports a different `backendId`                        |

```typescript
const db = await createEventSourcedDB({
  hooks: {
    onDeadLetter: (entry) => {
      toast.error(`Could not save "${entry.collectionId}": ${entry.message}`);
      analytics.track("sync_dead_letter", { reason: entry.reason, code: entry.code });
    },
    onSyncError: ({ phase, error }) => Sentry.captureException(error, { tags: { phase } }),
    onBackendMismatch: ({ expected, received }) =>
      console.warn("sync backend replaced", { expected, received }),
  },
  /* ... */
});
```

Hooks are for observation, not control flow — they cannot cancel or alter an event. Treat the values you are handed as read-only. Note that `onSyncStart` does _not_ fire when the call is deferred because another tab holds the lock.

### Conflict detection

With `conflictDetection: true`, push sends the row version the mutation was authored against as `baseVersion`. Servers **SHOULD** reject a stale base with code `CONFLICT` and `retryable: false`; the client then parks the event in the dead-letter queue with `reason: "conflict"` so you can prompt the user or resolve it manually. Row watermarks are maintained and replicas converge either way.

This is detection, not resolution — there is no automatic rebase. If you do nothing with the dead-letter queue, conflicting edits are dropped rather than silently overwriting.

### Multi-tab locking

`createBrowserEventSourcedDB` installs a Web Locks–backed `lock` by default so only one tab runs push/pull at a time. Other tabs resolve immediately with `{ deferred: true }` (and do not fire `onSyncStart`). Pass `lock: null` to opt out.

This serializes **sync**, not local writes — every tab can still mutate collections; TanStack DB persistence coordinates those. See [ARCHITECTURE.md](./ARCHITECTURE.md) (leader election / `tryRun`) for why the lock does not queue.

### Known limitations

Worth knowing before you ship:

| Topic                       | Behaviour today                                                                                                             | What to do                                                                                                           |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Offline + retries           | Network/transport outages back off without consuming `attemptCount`; only server responses spend the retry budget           | Use `startAutoSync({ isOnline })` to avoid deliberate offline calls; surface dead letters for server-side rejections |
| Dead-letter UI              | Rejected / exhausted events leave the outbox permanently                                                                    | Query `db.collections.deadletter` (or `onDeadLetter`) and offer retry/discard                                        |
| Log growth                  | Outbox/inbox grow until you compact                                                                                         | Call `pruneSyncedEvents({ olderThanMs })` on a schedule                                                              |
| Row watermark index         | `rowversions` is always maintained and is not pruned                                                                        | Expect one row per touched synced key until a future prune path exists                                               |
| Payload size                | `pushBatchSize` and optional `maxPushBytes` bound normal batches; an indivisible transaction can exceed the event-count cap | Set `maxPushBytes` for server/gateway limits; keep individual rows reasonably sized                                  |
| Conflicts                   | Optional stale-write detection only — no field merge or automatic rebase                                                    | Handle `reason: "conflict"` in deadletter yourself                                                                   |
| Concurrent edits to one row | Always-on row watermarks make same-row replicas converge on server order                                                    | Enable `conflictDetection` if the server should reject stale writes instead of applying last write wins              |
| Realtime                    | No SSE/WebSocket subscribe                                                                                                  | Use `db.startAutoSync()` for pending/reconnect/foreground sync plus an optional polling interval                     |

Deeper rationale and open issues: [ARCHITECTURE.md](./ARCHITECTURE.md).

For existing integrations, the legacy shapes still work:

```typescript
import type { SyncTransport } from "event-sourced-collection";

const transport: SyncTransport = {
  async push(events) {
    /* return confirmed event ids + globalSeq */
  },
  async pull(since) {
    /* return { events, cursor, hasMore } */
  },
};

const db = await createEventSourcedDB({ sync: transport /* ... */ });
```

## Opting out of sync

A new database starts with `syncEnabled: true`. The preference is stored in
`syncmeta`; omit the config option after the first run to reuse it. When disabled:

- `sync()` skips push/pull and returns an empty result with `batchHold: null`
- `manualSync()` still replays pending inbox events locally but does not hit the network
- `db.startAutoSync()` observes the same gate and does no network work

Toggle at runtime and await the durable write:

```typescript
const database = await ensureDb();
await database.setSyncEnabled(false);

const unsubscribe = database.subscribeSyncEnabled((enabled) => {
  console.log("sync enabled:", enabled);
});
// Call unsubscribe() when done.
```

Do not mirror this value into a domain settings collection. Use
`useDbSyncEnabled(database)` in React or `subscribeSyncEnabled` in framework-neutral
code. An explicit config value overrides the stored preference, which is useful
for authentication or tenant gates.

## React Native

Same helper shape via `createReactNativeEventSourcedDB` (from
`event-sourced-collection/react-native`). React Native can't auto-open the
database, so `modules` returns the `database` driver alongside the platform
functions. Shared options such as `sendPrevious` and `compactOnWrite` are forwarded.

```typescript
import { createReactNativeEventSourcedDB } from "event-sourced-collection/react-native";

const { ensureDb, db } = createReactNativeEventSourcedDB({
  collections: appCollections,
  sync,
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-native-db");
    const { createReactNativeSQLitePersistence, persistedCollectionOptions } =
      await import("@tanstack/react-native-db-sqlite-persistence");
    const { openDatabase } = await import("react-native-op-sqlite");

    return {
      createReactNativeSQLitePersistence,
      persistedCollectionOptions,
      createCollection,
      database: openDatabase({ name: "my-app.sqlite" }),
    };
  },
});

export { db, ensureDb };
```

Insert, update, delete, `useLiveQuery`, and `sync()` work the same as in the browser.

### Node

`createNodeEventSourcedDB` from `event-sourced-collection/node` accepts an open
`better-sqlite3`-compatible database through `modules`:

```typescript
import Database from "better-sqlite3";
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import { createNodeEventSourcedDB } from "event-sourced-collection/node";

const sqlite = new Database("my-app.sqlite");
const { ensureDb, db, close } = createNodeEventSourcedDB({
  collections: appCollections,
  sync,
  modules: {
    database: sqlite,
    createCollection,
    createNodeSQLitePersistence,
    persistedCollectionOptions,
  },
});

await ensureDb();
// Use db.collections.* and db.startAutoSync() / db.sync().
await close();
```

## Cleanup

Call the handle's `close()` to dispose the engine and release the platform:

```typescript
await close();
```

If you wired things up by hand with the low-level `createEventSourcedDB` + `createBrowserPlatform`, dispose them directly instead:

```typescript
db.dispose();
await platform.close();
```

## API

### Platform helpers

- `createBrowserEventSourcedDB` — `event-sourced-collection/browser`
- `createNodeEventSourcedDB` — `event-sourced-collection/node`
- `createReactNativeEventSourcedDB` — `event-sourced-collection/react-native`

| Option                     | Required     | Description                                                                                                                                                        |
| -------------------------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `collections`              | Yes          | Collection definitions, usually from `defineCollections` (`getKey`, optional `schemaVersion`, `localOnly`, `indexes[]`). Must not use any of the six reserved IDs. |
| `modules`                  | Yes          | Platform bindings plus `createCollection` and `persistedCollectionOptions`, either as an object or an object/async callback. Keeps platform imports in your app.   |
| `databaseName`             | Browser only | SQLite database file name                                                                                                                                          |
| `coordinatorDbName`        | No (browser) | Multi-tab coordinator name; defaults to `databaseName` without the `.sqlite` suffix                                                                                |
| `sync`                     | No           | Offline by default. Same shapes as `createEventSourcedDB`                                                                                                          |
| `syncEnabled`              | No           | Explicit override for the durable preference; new databases default to `true`                                                                                      |
| `schemaVersion`            | No           | Default `1` (persistence schema for collections)                                                                                                                   |
| Shared reliability options | No           | Includes `sendPrevious`, `compactOnWrite`, `maxPullPages`, `maxPushBytes`, retry/batch/conflict options, and hooks                                                 |
| `lock`                     | No           | Browser defaults to Web Locks; pass `null` to disable                                                                                                              |
| `debug`                    | No           | `boolean` or a custom logger                                                                                                                                       |

Returns `{ ensureDb, db, close }`:

- `ensureDb()` — resolves `modules` + setup once (deduped), returns the ready DB. The browser helper throws outside a browser environment.
- `db` — proxy that forwards to the instance after init and throws if used before `ensureDb()`.
- `close()` — disposes the engine and platform; the next `ensureDb()` re-initializes.

### `defineCollections(definitions)`

Identity helper that preserves literal collection keys and infers each row type from
`getKey`. Reuse its result for both `EventSourcedDB<typeof definitions>` and the
factory's `collections` option instead of declaring the map twice.

### `createLazySingleton(factory, options?)`

Dependency-free building block behind the helpers, available from
`event-sourced-collection/utils`. Wraps an async `factory` into
`{ ensure, proxy, reset }`: `ensure()` runs the factory once (deduped, retried after
failure), `proxy` forwards to the instance and throws until initialized, `reset()`
clears it. Accepts an optional `guard` and `notInitializedMessage`.

### `createEventSourcedDB(config)`

Low-level core for full control or non-standard platforms. The helpers above call this for you.

| Option                       | Required | Description                                                                                                                                                  |
| ---------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `persistence`                | Yes      | TanStack DB persistence config                                                                                                                               |
| `createCollection`           | Yes      | TanStack DB `createCollection`                                                                                                                               |
| `persistedCollectionOptions` | Yes      | From your platform package                                                                                                                                   |
| `collections`                | Yes      | Collection definitions, usually from `defineCollections`; must not use `outbox`, `inbox`, `deadletter`, `syncmeta`, `rowversions`, or hidden `outboxjournal` |
| `sync`                       | No       | Offline by default. Accepts `createHttpTransport`, typed `pushEvents`/`pullEvents`, URL config, or raw `SyncTransport`                                       |
| `syncEnabled`                | No       | Explicit override for the stored preference; new databases default to `true`                                                                                 |
| `schemaVersion`              | No       | Default `1` (persistence)                                                                                                                                    |
| Shared options               | No       | `clientId`, `maxPullPages`, `sendPrevious`, `compactOnWrite`, push limits, retry, backend mismatch, conflict detection, lock, hooks, and schema evolution    |
| `debug`                      | No       | `boolean` or a custom logger                                                                                                                                 |

Returns an object whose `collections` includes your registered collections plus
the five public built-ins (`outbox`, `inbox`, `deadletter`, `syncmeta`,
`rowversions`). Hidden `outboxjournal` is reserved but not exposed.

| Method                                      | Description                                                                                                                                          |
| ------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sync(options?)`                            | Push then pull. Accepts `{ signal }`; result includes `batchHold` and `errors`.                                                                      |
| `manualSync(options?)`                      | Same, plus replay of unresolved inbox rows even when sync is disabled. Adds `replayed`.                                                              |
| `getSyncEnabled()`                          | Reads the current engine gate.                                                                                                                       |
| `setSyncEnabled(enabled)`                   | Async, durable preference update in `syncmeta`.                                                                                                      |
| `subscribeSyncEnabled(listener)`            | Emits immediately and on changes; returns an unsubscribe function.                                                                                   |
| `startAutoSync(options?)`                   | Starts pending/reconnect/foreground sync with optional interval, debounce, connectivity check, retry delay, and signal. Returns `{ stop, syncNow }`. |
| `getSyncStatus()`                           | Current sync status, including pending/failed/dead-letter counts, cursor, backend ID, and last error.                                                |
| `subscribeSyncStatus(listener)`             | Calls `listener` immediately and on every relevant change. Returns an unsubscribe function.                                                          |
| `retryDeadLetter(eventId?)`                 | Pushes current outbound dead letters directly; requeues/replays inbound ones. Returns the number cleared.                                            |
| `discardDeadLetter(eventId?)`               | Drops dead-lettered events permanently. Returns the count.                                                                                           |
| `compact()`                                 | Folds unsynced outbox chains; serialized with sync.                                                                                                  |
| `pruneSyncedEvents(options?)`               | Deletes confirmed outbox and resolved inbox rows. Returns `{ outbox, inbox }`.                                                                       |
| `resetLocalReplica(options?)`               | Authoritatively clears this device's replica for a server rebuild; refuses unsynced changes unless `discardPending` is set.                          |
| `getPushLimits()` / `setPushLimits(limits)` | Reads/updates `pushBatchSize` and `maxPushBytes` for future batches.                                                                                 |
| `dispose()`                                 | Stops auto-sync controllers and releases subscriptions.                                                                                              |

## Subpath exports

| Subpath           | Contents                                                                 |
| ----------------- | ------------------------------------------------------------------------ |
| `/testing`        | `createMockSyncBackend` and mock backend types                           |
| `/worker`         | `createWorkerSyncTransport`, worker message/options types                |
| `/presets`        | `SYNC_PUSH_PRESETS`, `resolvePushLimits`                                 |
| `/utils`          | `createLazySingleton`, `resolveModules`, ID/logger helpers               |
| `/locks`          | `createWebLocksSyncLock`, `supportsWebLocks`                             |
| `/react/settings` | Deprecated settings-collection adapters; prefer `/react` engine bindings |

The root entry still re-exports these helpers for compatibility, but new code should
prefer the focused subpaths. `PullPageLimitError`, `BackendMismatchError`,
`defineCollections`, and `createHttpTransport` are exported from the root.

## Testing

`createMockSyncBackend()` is an in-memory server: it assigns sequence numbers, deduplicates by `eventId`, paginates, and can inject failures. Use it to test your sync wiring without standing up an API.

```typescript
import { createMockSyncBackend } from "event-sourced-collection/testing";

const backend = createMockSyncBackend({
  pageSize: 50,
  backendId: "test-backend",
  rejectPush: (event, attempt) =>
    attempt < 3 ? { message: "overloaded", retryable: true } : undefined,
});

const db = await createEventSourcedDB({ sync: backend /* ... */ });

// Pretend another device pushed something.
backend.seed({ collectionId: "todos", key: "t1", payload: { id: "t1", title: "Remote" } });
await db.sync();

// Simulate an outage, then a wiped server.
backend.failNextPushes(1, "offline");
backend.reset();
backend.setBackendId("test-backend-2");
```

`backend.events`, `backend.pushBatchSizes`, `backend.pushCalls`, and `backend.pullCalls` let you assert on what the client actually did.

### `createBrowserPlatform(deps, config)`

Import from `event-sourced-collection/browser`. Sets up browser SQLite + multi-tab coordinator.

### `createReactNativePlatform(deps, config)`

Import from `event-sourced-collection/react-native`. Sets up React Native SQLite persistence.
