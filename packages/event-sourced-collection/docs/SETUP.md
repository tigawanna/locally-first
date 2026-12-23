# Browser setup

A minimal TanStack Start setup has one required data-access file and a small app
shell. Domain settings are optional; sync preference and scheduling are owned by
the engine.

## `data-access-layer/collections.ts`

```ts
/**
 * Event-sourced local database for this app.
 *
 * Import `db` in components for reads/writes after startup.
 * Call `ensureDb()` once at app mount before touching collections.
 *
 * Built-in collections (never register these IDs):
 * - `db.collections.outbox` — local mutations waiting to upload
 * - `db.collections.inbox` — server events pulled to this device
 * - `db.collections.deadletter` — permanently rejected / exhausted retries
 * - `db.collections.syncmeta` — cursor, backend/client identity, sync preference
 * - `db.collections.rowversions` — always-on per-row event/sequence watermarks
 *
 * `outboxjournal` is a sixth, hidden reserved collection used to recover prepared
 * outbox writes and compacted-chain replacements.
 */

import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import {
  createHttpTransport,
  defineCollections,
  type EventSourcedDB,
  type EventSourcedHooks,
} from "event-sourced-collection";
import { toast } from "sonner";

export type User = {
  id: string;
  name: string;
  email: string;
  createdAt: number;
};

export type Todo = {
  id: string;
  userId: string;
  title: string;
  status: "pending" | "complete";
  createdAt: number;
  updatedAt: number;
};

// Domain preferences only; the engine persists `syncEnabled` in syncmeta.
export type AppSettings = {
  id: string;
  theme: "light" | "dark";
  language: string;
};

export const appCollections = defineCollections({
  users: {
    getKey: (user: User) => user.id,
    indexes: [{ select: (user: User) => user.id, name: "by-id" }],
  },
  todos: {
    getKey: (todo: Todo) => todo.id,
    indexes: [
      { select: (todo: Todo) => todo.id, name: "by-id" },
      { select: (todo: Todo) => todo.userId, name: "by-user" },
      { select: (todo: Todo) => todo.status, name: "by-status" },
      { select: (todo: Todo) => todo.title, name: "by-title" },
    ],
  },
  settings: { getKey: (settings: AppSettings) => settings.id },
});

export type AppDb = EventSourcedDB<typeof appCollections>;

const sync = createHttpTransport({
  push: "/api/sync/events",
  pull: "/api/sync/events",
  headers: () => ({
    Authorization: `Bearer ${localStorage.getItem("accessToken") ?? ""}`,
  }),
});

/** Observe-only lifecycle hooks. Errors are logged and swallowed by the package. */
const syncHooks: EventSourcedHooks = {
  onReady: ({ clientId, pullCursor }) => {
    if (import.meta.env.DEV) console.info("[sync] ready", { clientId, pullCursor });
  },
  onSyncError: ({ phase, error }) => {
    toast.error(`Sync ${phase} failed`, { description: error.message });
  },
  onDeadLetter: (entry) => {
    toast.warning("Event moved to dead letter", {
      description: `${entry.collectionId}/${String(entry.key)} — ${entry.message}`,
    });
  },
  onBackendMismatch: ({ expected, received, policy }) => {
    toast.message("Sync backend changed", {
      description: `Expected ${expected ?? "none"}, got ${received} (policy: ${policy}).`,
    });
  },
};

// Lazy singleton: ensureDb() opens SQLite once; db forwards after initialization.
export const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  debug: import.meta.env.DEV,
  collections: appCollections,
  sync,

  // Omit syncEnabled to reuse the durable device preference.
  eventSchemaVersion: 1,
  pullOverlap: 5,
  conflictDetection: true, // enable only when the server checks baseVersion
  retry: { maxAttempts: 8, baseDelayMs: 1_000, maxDelayMs: 5 * 60_000 },
  pushBatchSize: 20,
  backendMismatch: "fail", // the default: never sync with a different server by accident
  hooks: syncHooks,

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
```

`indexType` is omitted above because it defaults to `BasicIndex`. The default
`clientId` is generated and persisted in `syncmeta`; do not add a `localStorage`
client ID unless cloned database files need distinct identities.

## `data-access-layer/app-settings.ts`

Seed domain settings after `ensureDb()` has hydrated collections. Do not mirror the
engine's sync preference into this row.

```ts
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

## `components/common/EventSourcedSyncRunner.tsx`

Mount once in the app shell. The engine handles pending changes, reconnect,
foreground, retry delay, and the durable sync preference.

```tsx
import { useEffect } from "react";
import { ensureAppSettings } from "@/data-access-layer/app-settings";
import type { AppDb } from "@/data-access-layer/collections";

export function EventSourcedSyncRunner() {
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

## `routes/_dashboard/layout.tsx`

Wait for initialization before rendering collection consumers. There is no need to
block the first network sync.

```tsx
import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";

import { Spinner } from "@/components/ui/spinner";
import { ensureAppSettings } from "@/data-access-layer/app-settings";
import type { AppDb } from "@/data-access-layer/collections";

import { DashboardLayout } from "./-components/dashboard-sidebar/DashboardLayout";
import { getDashboardPrimaryRoutes } from "./-components/dashboard-sidebar/dashboard_routes";

export const Route = createFileRoute("/_dashboard")({
  component: DashboardShell,
});

function DashboardShell() {
  const [database, setDatabase] = useState<AppDb | null>(null);

  useEffect(() => {
    void ensureAppSettings().then(setDatabase);
  }, []);

  if (!database) {
    return (
      <div className="flex h-svh items-center justify-center">
        <Spinner className="size-8" />
      </div>
    );
  }

  return <DashboardLayout sidebarRoutes={getDashboardPrimaryRoutes()} sidebarLabel="Menu" />;
}
```

## Settings and manual sync UI

The settings route is rendered after DB initialization, so it can use the live `db`
proxy with `useDbSyncEnabled`. Await the durable write before showing success.

```tsx
import { useDbSyncEnabled } from "event-sourced-collection/react";
import { db } from "@/data-access-layer/collections";

function SyncToggle() {
  const syncEnabled = useDbSyncEnabled(db);

  return (
    <Switch checked={syncEnabled} onCheckedChange={(checked) => void db.setSyncEnabled(checked)} />
  );
}
```

For a **Sync now** button:

```tsx
import { useDbManualSync } from "event-sourced-collection/react";
import { db } from "@/data-access-layer/collections";

const { syncEnabled, syncing, syncMessage, runSync } = useDbManualSync({
  db,
  sync: () => db.manualSync(),
});
```

For non-React callers, use `database.sync({ signal })` or
`database.manualSync({ signal })`. Custom transports receive the signal as optional
context and should forward it to their I/O.
