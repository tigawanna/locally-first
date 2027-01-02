/**
 * The event log on better-sqlite3, with a file on disk. The first group of
 * numbers is the same work without an event log.
 *
 *   pnpm --filter event-sourced-sqlite bench:node
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import Database from "better-sqlite3";

import {
  type LibraryItem,
  makeLibraryItem,
  makeLibraryItems,
} from "../../../apps/bench-web/src/library-item";
import { createMockSyncBackend } from "../../event-sourced-collection/src/testing/mock-sync-backend";
import { betterSqlite3, openEventLog, type SyncTransport } from "../src/index";
import { itemTables, itemTableStatements } from "./item-table";

const rows = Number(process.argv[2] ?? 10_000);
const repeats = Number(process.argv[3] ?? 7);
const directory = mkdtempSync(join(tmpdir(), "event-sourced-sqlite-"));
const samples = new Map<string, number[]>();

async function timed<TResult>(
  name: string,
  work: () => TResult | Promise<TResult>,
): Promise<TResult> {
  const startedAt = performance.now();
  const result = await work();
  samples.set(name, [...(samples.get(name) ?? []), performance.now() - startedAt]);
  return result;
}

function connect(file: string) {
  const connection = new Database(join(directory, file));
  connection.pragma("journal_mode = WAL");
  return connection;
}

function openLog(connection: ReturnType<typeof connect>, sync?: SyncTransport) {
  return openEventLog({
    db: betterSqlite3(connection),
    migrate: {
      version: "1",
      run: () => itemTableStatements.forEach((statement) => connection.exec(statement)),
    },
    tables: itemTables,
    sync,
    pushBatchSize: 100,
  });
}

async function timeWrites(name: string, connection: ReturnType<typeof connect>): Promise<void> {
  const insert = connection.prepare(`INSERT INTO items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const insertItem = (item: LibraryItem) =>
    insert.run(
      item.id,
      item.title,
      item.overview,
      item.status,
      item.rating,
      Number(item.favorite),
      JSON.stringify(item.tags),
      JSON.stringify(item.externalIds),
      item.createdAt,
      item.updatedAt,
    );
  const insertAll = connection.transaction((items: LibraryItem[]) => items.forEach(insertItem));
  await timed(`${name}: import ${rows} in transactions of 500`, () => {
    for (let start = 0; start < rows; start += 500) {
      insertAll(makeLibraryItems(start, Math.min(500, rows - start)));
    }
  });
  const item = makeLibraryItem(rows + 5_000);
  await timed(`${name}: insert one`, () => insertItem(item));
  await timed(`${name}: update one`, () =>
    connection.prepare(`UPDATE items SET title = 'Renamed' WHERE id = ?`).run(item.id),
  );
  await timed(`${name}: delete one`, () =>
    connection.prepare(`DELETE FROM items WHERE id = ?`).run(item.id),
  );
  await timed(`${name}: update a tenth of the rows at once`, () =>
    connection.prepare(`UPDATE items SET rating = 5 WHERE rating = 7`).run(),
  );
}

async function timeQueries(connection: ReturnType<typeof connect>): Promise<void> {
  const queries = {
    "newest 50 active": `SELECT * FROM items WHERE status = 'active' ORDER BY created_at DESC LIMIT 50`,
    "search titles, newest 50": `SELECT * FROM items WHERE title LIKE '%number 99%' ORDER BY created_at DESC LIMIT 50`,
    "count and average by status": `SELECT status, COUNT(*), AVG(rating) FROM items GROUP BY status`,
    "every row": `SELECT * FROM items`,
  };
  for (const [name, sql] of Object.entries(queries)) {
    await timed(`query: ${name}`, () => connection.prepare(sql).all());
  }
}

try {
  for (let repeat = 0; repeat < repeats; repeat++) {
    const plain = connect(`${repeat}-plain.sqlite`);
    for (const statement of itemTableStatements) plain.exec(statement);
    await timeWrites("without event log", plain);
    plain.close();

    const backend = createMockSyncBackend({ backendId: "bench", pageSize: 500 });
    const connection = connect(`${repeat}.sqlite`);
    const events = await openLog(connection, backend);
    await timeWrites("with event log", connection);
    await timed(`push ${rows}`, () => events.sync());
    connection.close();

    const reopened = connect(`${repeat}.sqlite`);
    await timed("open the event log", () => openLog(reopened, backend));
    await timeQueries(reopened);
    reopened.close();

    const other = connect(`${repeat}-other.sqlite`);
    const otherEvents = await openLog(other, backend);
    await timed(`pull ${rows}`, () => otherEvents.sync());
    const { total } = other.prepare(`SELECT COUNT(*) AS total FROM items`).get() as {
      total: number;
    };
    if (total !== rows) throw new Error(`Expected ${rows} rows, got ${total}.`);
    other.close();
  }
  for (const [name, durations] of samples) {
    durations.sort((left, right) => left - right);
    const median = durations[Math.floor(durations.length / 2)]!;
    const worst = durations.at(-1)!;
    console.log(`${name.padEnd(60)} median ${median.toFixed(2)} ms, worst ${worst.toFixed(2)} ms`);
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
