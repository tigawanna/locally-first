/**
 * Does the echo of an older edit overwrite a newer edit that is still queued?
 * One device, one row, three ways to get a pull while an edit is waiting.
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import type { SyncTransport } from "../../src/core/types";
import { createMockSyncBackend } from "../../src/testing/mock-sync-backend";

type Note = { id: string; title: string; color: string };

const scenarios = [
  "edit during push",
  "push outage after a sync",
  "remote edit while queued",
] as const;

for (const scenario of scenarios) {
  const server = createMockSyncBackend();
  let duringPush: (() => Promise<unknown>) | null = null;
  const sync: SyncTransport = {
    pull: server.pull,
    push: async (events, context) => {
      const response = await server.push!(events, context);
      const action = duringPush;
      duringPush = null;
      await action?.();
      return response;
    },
  };
  const db = await createEventSourcedDB<{ notes: { getKey: (note: Note) => string } }>({
    sync,
    persistence: createNodeSQLitePersistence({ database: new Database(":memory:") }),
    createCollection,
    persistedCollectionOptions,
    collections: { notes: { getKey: (note: Note) => note.id } },
  });
  const { notes } = db.collections;
  const show = () => {
    const row = notes.get("n");
    return row ? `${row.title}/${row.color}` : "absent";
  };
  const edit = (change: Partial<Note>) =>
    notes.update("n", (draft) => void Object.assign(draft, change)).when("settled");

  await notes.insert({ id: "n", title: "old", color: "blue" }).when("settled");
  if (scenario === "edit during push") {
    duringPush = () => edit({ title: "new" });
    await db.sync();
  } else {
    await db.sync();
    await edit({ title: "new" });
    if (scenario === "remote edit while queued") {
      server.seed({
        collectionId: "notes",
        type: "update",
        key: "n",
        payload: { id: "n", title: "remote", color: "green" },
      });
    }
    server.failNextPushes(1);
    await db.sync();
  }
  const afterPull = show();
  await edit({ color: "red" });
  await db.sync();
  await db.sync();
  console.log(
    scenario.padEnd(26),
    "after the pull:",
    afterPull.padEnd(14),
    "after a second edit and sync:",
    show(),
    "| server:",
    server.events
      .map((event) => `${event.type}:${event.payload.title}/${event.payload.color}`)
      .join(" "),
  );
  db.dispose();
}
process.exit(0);
