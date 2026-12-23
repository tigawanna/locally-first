/** Opens this package for the histories it shares with `event-sourced-collection`. */
import { createCollection, createLiveQueryCollection } from "@tanstack/db";

import {
  SimulatedOutage,
  type Note,
  type OpenLibrary,
} from "../../../../event-sourced-collection/src/__tests__/oracles/sync-histories";
import { sqliteCollectionOptions } from "../../collection";
import { createBetterSqlite3Driver } from "../../drivers/better-sqlite3";
import { openEventSourcedSqlite } from "../../engine";

/**
 * Rows are written through a TanStack collection and read from a live query,
 * as an app does. `recordLocalEchoes` and `eventHistory` have no counterpart
 * here, and folding happens on every write, so `compact` has nothing to do.
 */
export const openSqliteLibrary: OpenLibrary = async (sqlite, sync, options) => {
  const { compactOnWrite, conflictDetection, pullOverlap, pushBatchSize } = options;
  const engine = await openEventSourcedSqlite({
    driver: createBetterSqlite3Driver(sqlite),
    collections: { notes: { key: "id", indexes: ["title"] } },
    sync: { push: (events) => sync.push([...events]), pull: (since) => sync.pull(since) },
    foldPendingUpdates: compactOnWrite,
    conflictDetection,
    pullOverlap,
    pushBatchSize,
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
  });
  const notes = createCollection(sqliteCollectionOptions<Note>({ engine, collectionId: "notes" }));
  const allNotes = createLiveQueryCollection((q) => q.from({ note: notes }));
  await allNotes.preload();

  return {
    rows: () =>
      Object.fromEntries(
        [...allNotes.values()].map(({ id, title, color }) => [
          id,
          color === undefined ? { id, title } : { id, title, color },
        ]),
      ),
    insert: async (rows) => void (await notes.insert(rows).when("settled")),
    replace: async (rows) => {
      const ids = rows.map((row) => row.id);
      const edit = notes.update(ids, (drafts) => {
        for (const [index, draft] of drafts.entries()) {
          const { title, color } = rows[index]!;
          draft.title = title;
          if (color === undefined) delete draft.color;
          else draft.color = color;
        }
      });
      await edit.when("settled");
    },
    remove: async (ids) => void (await notes.delete(ids).when("settled")),
    // An outage during the pull is thrown here, not returned as a result.
    sync: async () => {
      try {
        await engine.sync();
      } catch (error) {
        if (!(error instanceof SimulatedOutage)) throw error;
      }
    },
    compact: async () => {},
    prune: async () => void (await engine.prune()),
    queued: async () => (await engine.pendingEvents()).length,
    parked: async () =>
      (await engine.deadLetters()).map(({ type, key, reason }) => `${type} ${key}: ${reason}`),
    close: () => {
      void allNotes.cleanup();
      void notes.cleanup();
    },
  };
};
