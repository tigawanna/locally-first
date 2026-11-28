# Realworld app

Reference browser consumer of `event-sourced-collection` in a TanStack Start app.

## Run

From the monorepo root:

```bash
pnpm install
pnpm --filter event-sourced-collection build
pnpm --filter realworld dev
```

Open [http://localhost:3130](http://localhost:3130).

## Project layout

| Path                                               | Role                                                                       |
| -------------------------------------------------- | -------------------------------------------------------------------------- |
| `src/data-access-layer/collections.ts`             | `defineCollections`, HTTP transport, DB factory; exports `ensureDb` + `db` |
| `src/data-access-layer/app-settings.ts`            | Seeds theme/language only; sync preference stays engine-owned              |
| `src/data-access-layer/sync-events.ts`             | Optional `sync({ signal })` / `manualSync({ signal })` wrappers            |
| `src/hooks/common/use-event-sourced-sync.ts`       | Starts/stops `db.startAutoSync()`                                          |
| `src/components/common/EventSourcedSyncRunner.tsx` | Mount-once automatic-sync lifecycle                                        |
| `src/routes/_dashboard/layout.tsx`                 | Waits for DB initialization before rendering collection consumers          |
| `src/routes/api/sync/events.ts`                    | Server push/pull API (`POST` + `GET ?since=`)                              |
| `src/server/sync/remote.ts`                        | Drizzle persistence for the server event log                               |

## How the client is wired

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

`modules` keeps platform imports lazy and lets the app choose its TanStack DB
flavor. `defineCollections` avoids declaring the collection map twice. The default
client ID is persisted by the engine; no manual `localStorage` identity setup is
needed.

The root mounts `EventSourcedSyncRunner`, which starts this controller after
initialization:

```typescript
const autoSync = database.startAutoSync({
  intervalMs: 60_000,
  debounceMs: 250,
  isOnline: () => navigator.onLine,
});

// On unmount:
autoSync.stop();
```

Automatic sync respects the durable engine preference. Use
`await db.setSyncEnabled(enabled)`, `subscribeSyncEnabled`, or
`useDbSyncEnabled(db)` instead of mirroring `syncEnabled` into app settings.

## Sync flow

1. A mutation writes a prepared outbox event and updates the row watermark.
2. Auto-sync pushes pending events; the server assigns `globalSeq`.
3. Pull downloads newer events into inbox.
4. Replay applies full-row mutations and advances per-row watermarks so concurrent
   same-row edits converge on server order.

This app does not include the example app's Events inspector or Settings toggle.
Those UI concerns, along with auth, tenant scoping, retention, and conflict
resolution, remain userland.

## Simulate another device

POST a complete event with a unique ID:

```bash
curl -X POST http://localhost:3130/api/sync/events \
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

Wait for automatic sync or call `db.sync({ signal })` / `db.manualSync({ signal })`
from application code.

## Further reading

- Package docs: [packages/event-sourced-collection/README.md](../../packages/event-sourced-collection/README.md)
- Browser setup: [packages/event-sourced-collection/docs/SETUP.md](../../packages/event-sourced-collection/docs/SETUP.md)
- Design decisions: [packages/event-sourced-collection/ARCHITECTURE.md](../../packages/event-sourced-collection/ARCHITECTURE.md)
