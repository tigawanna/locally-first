/**
 * Times single writes on internal collections while they already hold many rows,
 * with and without indexes, to find what makes a write slower as history grows.
 *
 *   pnpm exec tsx scripts/collection-test-scripts/profile-write-growth.ts [rows]
 */
import { BasicIndex, BTreeIndex, createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

type EventRow = {
  eventId: string;
  key: string;
  collectionId: string;
  sync: boolean;
  localSeq: number;
  timestamp: number;
  nextAttemptAt: number | null;
  payload: object;
};

const rowCount = Number(process.argv[2] ?? 10_000);
const writes = 10;

function makeEvent(index: number): EventRow {
  const id = String(index).padStart(6, "0");
  return {
    eventId: `event-${id}`,
    key: `row-${id}`,
    collectionId: "items",
    sync: true,
    localSeq: index,
    timestamp: 1_700_000_000_000 + index,
    nextAttemptAt: null,
    payload: { id, text: "x".repeat(500) },
  };
}

const indexSelectors = {
  "by-key": (row: EventRow) => row.key,
  "by-sync": (row: EventRow) => row.sync,
  "by-collection": (row: EventRow) => row.collectionId,
  "by-local-seq": (row: EventRow) => row.localSeq,
  "by-next-attempt": (row: EventRow) => row.nextAttemptAt,
  "by-timestamp": (row: EventRow) => row.timestamp,
};

async function measure(
  label: string,
  indexNames: ReadonlyArray<keyof typeof indexSelectors>,
  indexType: typeof BasicIndex | typeof BTreeIndex = BasicIndex,
): Promise<void> {
  const sqlite = new Database(":memory:");
  const persistence = createNodeSQLitePersistence({ database: sqlite });
  const open = () => {
    const collection = createCollection(
      persistedCollectionOptions<EventRow, string>({
        id: "events",
        getKey: (row) => row.eventId,
        persistence,
        schemaVersion: 1,
        gcTime: Number.POSITIVE_INFINITY,
      }),
    );
    for (const name of indexNames) {
      collection.createIndex(indexSelectors[name] as never, { name, indexType } as never);
    }
    collection.subscribeChanges(() => {});
    return collection;
  };
  const events = open();
  await events.preload();
  const importStarted = performance.now();
  await events
    .insert(Array.from({ length: rowCount }, (_, index) => makeEvent(index)))
    .when("settled");
  const importMs = performance.now() - importStarted;

  const time = async (write: (index: number) => Promise<unknown>) => {
    const started = performance.now();
    for (let index = 0; index < writes; index++) await write(index);
    return Number(((performance.now() - started) / writes).toFixed(1));
  };
  const insertMs = await time((index) =>
    events.insert(makeEvent(rowCount + index)).when("settled"),
  );
  const updateMs = await time((index) =>
    events
      .update(`event-${String(index * 7).padStart(6, "0")}`, (draft) => {
        draft.sync = !draft.sync;
      })
      .when("settled"),
  );
  const deleteMs = await time((index) =>
    events.delete(`event-${String(index * 11).padStart(6, "0")}`).when("settled"),
  );
  console.log({ label, importMs: Math.round(importMs), insertMs, updateMs, deleteMs });
  sqlite.close();
}

const all = Object.keys(indexSelectors) as Array<keyof typeof indexSelectors>;
await measure("no index", []);
for (const name of all) await measure(name, [name]);
await measure("all, BasicIndex", all);
await measure("all, BTreeIndex", all, BTreeIndex);
