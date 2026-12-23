import Database from "better-sqlite3";
import { afterEach } from "vite-plus/test";

import { createMockSyncBackend } from "../../../event-sourced-collection/src/testing/mock-sync-backend";
import { createQueuedDriver, type SqliteDriver, type SqlRow } from "../driver";
import { type EngineOptions, openEventSourcedSqlite } from "../engine";

export { createMockSyncBackend };

export type Todo = {
  id: string;
  title: string;
  rank?: number | null;
  done?: boolean;
  nested?: { tag: string };
};

export const todoCollections = {
  todos: { key: "id", indexes: ["rank", ["done", "rank"], "nested.tag"] },
} as const;

const openDatabases: Array<InstanceType<typeof Database>> = [];
afterEach(() => {
  for (const database of openDatabases.splice(0)) database.close();
});

export type TestDevice = {
  database: InstanceType<typeof Database>;
  driver: SqliteDriver;
  /** Every statement run, newest last. */
  statements: string[];
  /** Throws from the statement for which this returns true, like a crash there. */
  failWhen: (shouldFail: ((sql: string) => boolean) | null) => void;
};

export function createTestDevice(existing?: InstanceType<typeof Database>): TestDevice {
  const database = existing ?? new Database(":memory:");
  if (!existing) openDatabases.push(database);
  const statements: string[] = [];
  let shouldFail: ((sql: string) => boolean) | null = null;
  const driver = createQueuedDriver({
    execute: (sql, params) => {
      statements.push(sql);
      if (shouldFail?.(sql)) throw new Error("simulated crash");
      const statement = database.prepare(sql);
      if (statement.reader) return statement.all(...params) as SqlRow[];
      statement.run(...params);
      return [];
    },
    close: () => {},
  });
  return {
    database,
    driver,
    statements,
    failWhen: (next) => {
      shouldFail = next;
    },
  };
}

export async function openTodoEngine(
  options: Partial<EngineOptions> = {},
  device = createTestDevice(),
) {
  const engine = await openEventSourcedSqlite({
    driver: device.driver,
    collections: todoCollections,
    ...options,
  });
  return { engine, device };
}

/** Live rows by key, read straight from the table. */
export function readTodos(device: TestDevice): Record<string, Todo> {
  const rows = device.database
    .prepare(`SELECT key, data FROM es_rows_todos WHERE data IS NOT NULL ORDER BY key`)
    .all() as Array<{ key: string; data: string }>;
  return Object.fromEntries(rows.map((row) => [row.key, JSON.parse(row.data) as Todo]));
}
