/** Which SQL each live query leads to, and where its time goes. */
import { createCollection, createLiveQueryCollection } from "@tanstack/db";
import Database from "better-sqlite3";

import { type LibraryItem, makeLibraryItems } from "../../../../apps/bench-web/src/library-item";
import { createQueuedDatabase, openEventLog, type SqlRow } from "../../src/index";
import { syncedCollectionOptions } from "../../src/tanstack";
import { insertItems, itemTables, itemTableStatements } from "../item-table";

const database = new Database(":memory:");
let log: string[] = [];
const events = await openEventLog({
  db: createQueuedDatabase({
    execute: (sql, params) => {
      const startedAt = performance.now();
      const statement = database.prepare(sql);
      let rows: SqlRow[] = [];
      if (statement.reader) rows = statement.all(...params) as SqlRow[];
      else statement.run(...params);
      const duration = (performance.now() - startedAt).toFixed(1);
      log.push(
        `  ${duration} ms, ${JSON.stringify(rows).length} bytes: ${sql.replace(/\s+/g, " ")}`,
      );
      return rows;
    },
    close: () => {},
  }),
  migrate: {
    version: "1",
    run: () => itemTableStatements.forEach((statement) => database.exec(statement)),
  },
  tables: itemTables,
});
await events.transaction((app) => insertItems(app, makeLibraryItems(0, 10_000)));

for (const kind of ["every row", "titles", "newest"] as const) {
  for (let repeat = 0; repeat < 2; repeat++) {
    const items = createCollection(
      syncedCollectionOptions<LibraryItem>({ events, collectionId: "items" }),
    );
    log = [];
    const startedAt = performance.now();
    const query = createLiveQueryCollection((q) => {
      const all = q.from({ item: items });
      if (kind === "every row") return all;
      if (kind === "newest") return all.orderBy(({ item }) => item.createdAt, "desc").limit(50);
      return all.orderBy(({ item }) => item.title, "asc").limit(50) as typeof all;
    });
    await query.preload();
    console.log(kind, (performance.now() - startedAt).toFixed(1), "ms", items.size, "in memory");
    if (repeat === 1) console.log(log.join("\n"));
  }
}
