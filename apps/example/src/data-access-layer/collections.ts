/**
 * Event-sourced local database for this app.
 *
 * Import `db` in components for reads/writes after startup.
 * Call `ensureDb()` once at app mount (see dashboard layout) before touching collections.
 *
 * Also exported:
 * - Row types (`User`, `Todo`, `AppSettings`), `appCollections`, and `AppDb`
 *
 * Related files:
 * - `app-settings.ts` — seeds domain settings after collection hydration
 * - `sync-events.ts` — optional wrappers around `db.sync()` / `db.manualSync()`
 * - `EventSourcedSyncRunner.tsx` — starts engine-owned automatic sync
 *
 * Built-in collections (always present, do not register these names):
 * - `db.collections.outbox` — local mutations waiting to upload
 * - `db.collections.inbox` — server events pulled to this device
 * - `db.collections.deadletter` — permanently rejected / exhausted retries
 * - `db.collections.syncmeta` — pull cursor, backend/client identity, sync preference
 * - `db.collections.rowversions` — per-row event/sequence watermarks (always on)
 *
 * `outboxjournal` is a sixth, hidden reserved collection for prepared-write recovery.
 */

import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import {
  createHttpTransport,
  defineCollections,
  type EventSourcedDB,
  type EventSourcedHooks,
} from "event-sourced-collection";
import { toast } from "sonner";

// Row shapes stored in SQLite — one type per registered collection below.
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

// Singleton domain preferences. Use id `"app"` (see APP_SETTINGS_ID in app-settings.ts).
// The engine owns and persists the sync preference, so it is not mirrored here.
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

/** Observe-only lifecycle hooks. Throws are swallowed by the package. */
const syncHooks: EventSourcedHooks = {
  onReady: ({ clientId, pullCursor }) => {
    if (import.meta.env.DEV) {
      console.info("[sync] ready", { clientId, pullCursor });
    }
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
  onSyncComplete: ({ trigger, result }) => {
    if (!import.meta.env.DEV) return;
    if (result.deferred || result.errors.length > 0) return;
    if (result.pushed === 0 && result.pulled === 0 && result.deadLettered === 0) return;
    console.info(`[sync] ${trigger} complete`, result);
  },
};

// Lazy singleton: ensureDb() opens SQLite once; db proxy forwards after init.
export const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  debug: import.meta.env.DEV,
  collections: appCollections,
  sync,

  // Omit syncEnabled to reuse the durable engine preference across reloads.
  eventSchemaVersion: 1,

  // Re-pull a few seqs as insurance for servers that assign sequences before commit.
  pullOverlap: 5,

  // This demo server checks baseVersion and rejects stale edits with CONFLICT.
  conflictDetection: true,

  retry: {
    maxAttempts: 8,
    baseDelayMs: 1_000,
    maxDelayMs: 5 * 60_000,
  },
  pushBatchSize: 20,
  maxPushBytes: 1_000_000,

  // A recreated server DB triggers an authoritative local replica rebuild.
  backendMismatch: "resetCursor",
  hooks: syncHooks,

  // Function form keeps SSR bundles from loading wa-sqlite/OPFS until first ensureDb().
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
