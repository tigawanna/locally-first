# Example app

Reference implementation for `event-sourced-collection` in a TanStack Start browser
app.

## Run

From the monorepo root:

```bash
pnpm install
pnpm --filter event-sourced-collection build
pnpm --filter example dev
```

Open [http://localhost:3091](http://localhost:3091).

## Project layout

| Path                                         | Role                                                                       |
| -------------------------------------------- | -------------------------------------------------------------------------- |
| `src/data-access-layer/collections.ts`       | `defineCollections`, HTTP transport, DB factory; exports `ensureDb` + `db` |
| `src/data-access-layer/app-settings.ts`      | Seeds theme/language only; sync preference stays engine-owned              |
| `src/data-access-layer/sync-events.ts`       | Optional `sync({ signal })` / `manualSync({ signal })` wrappers            |
| `src/hooks/common/use-event-sourced-sync.ts` | Starts/stops `db.startAutoSync()`                                          |
| `src/routes/_dashboard/layout.tsx`           | Waits for DB initialization before rendering collection consumers          |
| `src/routes/_dashboard/events/`              | Outbox/inbox/dead-letter inspector with **Sync now**                       |
| `src/routes/api/sync/events.ts`              | Server push/pull API (`POST` + `GET ?since=`)                              |
| `src/server/sync/remote.ts`                  | Drizzle persistence for the server event log                               |

## How the client is wired

`collections.ts` uses one typed registry for both inference and runtime:

```typescript
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import { createHttpTransport, defineCollections } from "event-sourced-collection";

const collections = defineCollections({
  users: { getKey: (user: User) => user.id },
  todos: { getKey: (todo: Todo) => todo.id },
  settings: { getKey: (settings: AppSettings) => settings.id },
});

const sync = createHttpTransport({
  push: "/api/sync/events",
  pull: "/api/sync/events",
  headers: () => ({ Authorization: `Bearer ${getAccessToken()}` }),
});

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections,
  sync,
  conflictDetection: true, // this demo server rejects stale baseVersion writes
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const platform = await import("@tanstack/browser-db-sqlite-persistence");
    return { ...platform, createCollection };
  },
});
```

- **`modules`** — dynamic imports keep platform code out of SSR bundles; you choose
  `@tanstack/react-db` here.
- **`ensureDb()`** — call once at startup; persisted collections hydrate before it
  resolves.
- **`db`** — import anywhere after initialization; the proxy forwards to the
  singleton.
- **Identity and preference** — the engine persists `clientId` and `syncEnabled` in
  `syncmeta`. Do not mirror the preference into app settings.

The app shell starts automatic sync and stops it on unmount:

```typescript
const database = await ensureAppSettings();
const autoSync = database.startAutoSync({
  intervalMs: 60_000,
  debounceMs: 250,
  isOnline: () => navigator.onLine,
});

// During teardown:
autoSync.stop();
```

The Settings toggle uses `useDbSyncEnabled(db)` and awaits
`db.setSyncEnabled(checked)`. The Events page uses `useDbManualSync({ db, sync })`.
Both read engine state rather than a settings row.

## Sync flow in this app

1. A collection mutation appends a durable **prepared** outbox row and updates the
   always-on row watermark.
2. Recovery confirms domain state; `manualSync()` or auto-sync pushes pending rows
   to `POST /api/sync/events`.
3. The server assigns `globalSeq`; confirmed outbox rows flip to `sync: true`.
4. Pull fetches newer events from `GET /api/sync/events?since=<cursor>`.
5. Remote events land in **inbox**, replay into collections, advance row watermarks,
   and flip to `sync: true`.

Use the **Events** page (`/events`) to inspect outbox, inbox, and dead letters.
**Sync now** works from any tab. The demo server implements transaction grouping,
event-ID deduplication, stable backend identity, and stale-`baseVersion` conflicts.
Authentication, tenant scoping, retention, and conflict-resolution UI are not
provided by the package and remain application responsibilities.

## Simulate another device

POST a complete fake event directly to the server (unique `eventId` required):

```bash
curl -X POST http://localhost:3091/api/sync/events \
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

Then click **Sync now** on `/events` or wait for automatic sync. The event appears
in inbox and the todo shows up locally.

Check server state:

```bash
curl "http://localhost:3091/api/sync/events?since=0"
```

## Further reading

- Package docs: [packages/event-sourced-collection/README.md](../../packages/event-sourced-collection/README.md)
- Browser setup: [packages/event-sourced-collection/docs/SETUP.md](../../packages/event-sourced-collection/docs/SETUP.md)
- Design decisions: [packages/event-sourced-collection/ARCHITECTURE.md](../../packages/event-sourced-collection/ARCHITECTURE.md)
