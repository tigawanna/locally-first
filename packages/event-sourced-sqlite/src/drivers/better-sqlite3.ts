import type { Database } from "better-sqlite3";

import { createQueuedDriver, type SqliteDriver, type SqlRow } from "../driver";

/** Driver for Node with an open better-sqlite3 database. */
export function createBetterSqlite3Driver(database: Database): SqliteDriver {
  database.pragma("journal_mode = WAL");
  return createQueuedDriver({
    execute: (sql, params) => {
      const statement = database.prepare(sql);
      if (statement.reader) return statement.all(...params) as SqlRow[];
      statement.run(...params);
      return [];
    },
    close: () => {
      database.close();
    },
  });
}
