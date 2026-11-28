# locally-first

A collection of TypeScript local-first tools, including an event-sourced approach
using TanStack DB and Drizzle.

## Packages

| Package                                                           | Description                                      |
| ----------------------------------------------------------------- | ------------------------------------------------ |
| [`event-sourced-collection`](./packages/event-sourced-collection) | Event-sourced local-first DB on TanStack DB      |
| [`event-sourced-drizzle`](./packages/event-sourced-drizzle)       | Drizzle ORM sync engine with inbox/outbox tables |
| [`@repo/typescript-config`](./packages/typescript-config)         | Shared TypeScript config                         |

## Apps

| App                             | Description                                                  |
| ------------------------------- | ------------------------------------------------------------ |
| [`example`](./apps/example)     | TanStack Start demo: notes, outbox/inbox UI, server sync API |
| [`realworld`](./apps/realworld) | TanStack Start reference consumer                            |

## Event-sourced collection quick start

```typescript
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import { createHttpTransport, defineCollections } from "event-sourced-collection";

const collections = defineCollections({
  todos: { getKey: (todo: { id: string; title: string }) => todo.id },
});

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections,
  sync: createHttpTransport({
    push: "/api/sync/events",
    pull: "/api/sync/events",
  }),
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const platform = await import("@tanstack/browser-db-sqlite-persistence");
    return { ...platform, createCollection };
  },
});

const database = await ensureDb();
const autoSync = database.startAutoSync({ intervalMs: 60_000 });

// Read/write through database.collections.todos or the db proxy after ensureDb().
// Call autoSync.stop() during teardown.
```

The default client identity and sync preference are persisted by the engine. Use
`await database.setSyncEnabled(enabled)`, `subscribeSyncEnabled`, or
`useDbSyncEnabled` instead of mirroring the preference into app settings. Server
auth, tenant policy, retention, and conflict-resolution UI remain userland.

Full guide:
[packages/event-sourced-collection/README.md](./packages/event-sourced-collection/README.md).

## Scripts

```bash
pnpm build          # build all packages/apps
pnpm dev            # dev all (turbo)
pnpm test           # run tests (all packages)
pnpm check-types    # typecheck all
```

Build or test a single package:

```bash
pnpm --filter event-sourced-collection test
pnpm --filter event-sourced-drizzle test
pnpm --filter example check-types
```
