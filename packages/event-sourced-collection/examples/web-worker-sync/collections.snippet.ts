/**
 * Snippet — wire a worker-backed SyncTransport into createBrowserEventSourcedDB.
 * Not imported by the package build; copy into your app's collections.ts.
 */
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";
import { defineCollections, type EventSourcedDB } from "event-sourced-collection";
import { createWorkerSyncTransport } from "event-sourced-collection/worker";

type Todo = {
  id: string;
  title: string;
};

const appCollections = defineCollections({
  todos: { getKey: (todo: Todo) => todo.id },
});

type AppDb = EventSourcedDB<typeof appCollections>;

const syncWorker = new Worker(new URL("./sync.worker.ts", import.meta.url), {
  type: "module",
});

const sync = createWorkerSyncTransport({
  worker: syncWorker,
  pushUrl: "/api/sync/events",
  pullUrl: "/api/sync/events",
  getHeaders: () => ({
    Authorization: `Bearer ${localStorage.getItem("accessToken") ?? ""}`,
  }),
});

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections: appCollections,
  sync,
  modules: async () => {
    const { createCollection } = await import("@tanstack/db");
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
      persistedCollectionOptions,
      createCollection,
    };
  },
});

export async function startAutoSync() {
  const database: AppDb = await ensureDb();
  return database.startAutoSync({ isOnline: () => navigator.onLine });
}

export { db, ensureDb };
