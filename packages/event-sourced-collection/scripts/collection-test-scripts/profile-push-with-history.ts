/**
 * Pushes 100 new events on a database that already holds many settled ones.
 * Run with a CPU profile to see what still grows with history:
 *
 *   node --import tsx --cpu-prof scripts/collection-test-scripts/profile-push-with-history.ts 10000
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import { createMockSyncBackend } from "../../src/testing";

type Item = { id: string; text: string };
const historyRows = Number(process.argv[2] ?? 10_000);
const makeItems = (from: number, count: number): Item[] =>
  Array.from({ length: count }, (_, index) => ({
    id: `item-${from + index}`,
    text: "x".repeat(500),
  }));

const db = await createEventSourcedDB({
  persistence: createNodeSQLitePersistence({ database: new Database(":memory:") }),
  createCollection,
  persistedCollectionOptions,
  collections: { items: { getKey: (item: Item) => item.id } },
  sync: createMockSyncBackend(),
});

async function time(label: string, run: () => Promise<unknown>): Promise<void> {
  const started = performance.now();
  await run();
  console.log(label.padEnd(28), `${(performance.now() - started).toFixed(0)} ms`);
}

await time(`insert ${historyRows}`, () =>
  db.collections.items.insert(makeItems(0, historyRows)).when("settled"),
);
await time(`push ${historyRows}`, () => db.sync());
for (let round = 0; round < 5; round++) {
  await db.collections.items.insert(makeItems(historyRows + round * 100, 100)).when("settled");
  await time("push 100 with history", () => db.sync());
}
await time("insert 1", () => db.collections.items.insert({ id: "one", text: "1" }).when("settled"));
await time("update 1", () =>
  db.collections.items.update("one", (draft) => void (draft.text = "2")).when("settled"),
);
await time("delete 1", () => db.collections.items.delete("one").when("settled"));
db.dispose();
