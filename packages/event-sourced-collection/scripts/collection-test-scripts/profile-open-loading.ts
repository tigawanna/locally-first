/**
 * Times opening a database with pushed history for each loading choice, then
 * one edit. Node uses the same coordinator as React Native, so the ratios carry
 * over to a phone; the milliseconds do not.
 *
 *   pnpm exec tsx scripts/collection-test-scripts/profile-open-loading.ts 10000
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import type { CreateCollectionFn } from "../../src/core/persisted-collection";
import type { CollectionLoading } from "../../src/core/types";
import { createMockSyncBackend } from "../../src/testing";

type Item = { id: string; title: string; overview: string; createdAt: number };

const rowCount = Number(process.argv[2] ?? 10_000);
const repeats = 7;
const directory = mkdtempSync(join(tmpdir(), "profile-open-loading-"));
const databasePath = join(directory, "items.sqlite");

async function openDatabase(eventHistory: CollectionLoading, itemLoading: CollectionLoading) {
  const sqlite = new Database(databasePath);
  const db = await createEventSourcedDB({
    persistence: createNodeSQLitePersistence({ database: sqlite }),
    createCollection: createCollection as CreateCollectionFn,
    persistedCollectionOptions,
    collections: { items: { getKey: (item: Item) => item.id, loading: itemLoading } },
    eventHistory,
    clientId: "device",
    sync: createMockSyncBackend({ backendId: "backend" }),
  });
  const close = () => {
    db.dispose();
    sqlite.close();
  };
  return { db, close };
}

const median = (values: number[]) => values.sort((a, b) => a - b)[Math.floor(values.length / 2)]!;

try {
  const { db, close } = await openDatabase("all", "all");
  const items = Array.from({ length: rowCount }, (_, index) => ({
    id: `item-${index}`,
    title: `Item ${index}`,
    overview: "A long-running story told in short chapters. ".repeat(8),
    createdAt: index,
  }));
  await db.collections.items.insert(items).when("settled");
  while ((await db.sync()).pushed > 0);
  close();

  const choices: Array<[CollectionLoading, CollectionLoading]> = [
    ["all", "all"],
    ["onDemand", "all"],
    ["all", "onDemand"],
    ["onDemand", "onDemand"],
  ];
  for (const [eventHistory, itemLoading] of choices) {
    const openTimes: number[] = [];
    const insertTimes: number[] = [];
    for (let run = 0; run < repeats; run++) {
      const openStart = performance.now();
      const opened = await openDatabase(eventHistory, itemLoading);
      openTimes.push(performance.now() - openStart);
      const insertStart = performance.now();
      const newItem = { id: crypto.randomUUID(), title: "New", overview: "", createdAt: run };
      await opened.db.collections.items.insert(newItem).when("settled");
      insertTimes.push(performance.now() - insertStart);
      opened.close();
    }
    console.log(
      `history ${eventHistory}, items ${itemLoading}: open ${median(openTimes).toFixed(0)} ms, insert ${median(insertTimes).toFixed(1)} ms`,
    );
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
