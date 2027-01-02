import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";

import Database from "better-sqlite3";
import { afterEach } from "vite-plus/test";

import { createMockSyncBackend } from "../../../event-sourced-collection/src/testing/mock-sync-backend";
import {
  betterSqlite3,
  type ExpoDatabase,
  expoSqlite,
  type OpDatabase,
  opSqlite,
} from "../adapters";
import { createQueuedDatabase, type SqlRow, type SqlValue } from "../database";
import { type EventLog, type EventLogOptions, openEventLog } from "../event-log";

export { createMockSyncBackend };

export type Connection = InstanceType<typeof Database>;

type MockSyncBackend = ReturnType<typeof createMockSyncBackend>;

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});

export function createFile(): string {
  const directory = mkdtempSync(join(tmpdir(), "event-log-"));
  cleanups.push(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, "app.db");
}

export function connect(path = ":memory:"): Connection {
  const connection = new Database(path, { timeout: 0 });
  connection.pragma("foreign_keys = ON");
  cleanups.push(() => connection.close());
  return connection;
}

function runStatement(connection: Connection, sql: string, params: SqlValue[] = []): SqlRow[] {
  const statement = connection.prepare(sql);
  if (statement.reader) return statement.all(...params) as SqlRow[];
  statement.run(...params);
  return [];
}

/** Behaves like expo-sqlite: `useNewConnection` really opens the file again. */
export function asExpoDatabase(connection: Connection): ExpoDatabase & { connection: Connection } {
  return {
    connection,
    databasePath: connection.name,
    options: { enableChangeListener: true },
    getAllSync: (sql, params) => runStatement(connection, sql, params),
    closeSync: () => void connection.close(),
  };
}

export const openExpoDatabase = (
  name: string,
  _options: object,
  directory: string,
): ExpoDatabase & { connection: Connection } =>
  asExpoDatabase(new Database(join(directory, name), { timeout: 0 }));

/** Behaves like op-sqlite. */
export function asOpDatabase(connection: Connection): OpDatabase {
  return {
    executeSync: (sql, params) => ({ rows: runStatement(connection, sql, params) }),
    getDbPath: () => connection.name,
    close: () => void connection.close(),
  };
}

export const openOpDatabase = ({
  name,
  location,
}: {
  name: string;
  location: string;
}): OpDatabase => asOpDatabase(new Database(join(location, basename(name)), { timeout: 0 }));

export type ConnectionKind = "shared" | "expo" | "op" | "queued";

/** The event log's own way into the database that `connection` has open. */
export function eventLogDatabase(connection: Connection, kind: ConnectionKind) {
  if (kind === "expo") return expoSqlite(asExpoDatabase(connection), openExpoDatabase);
  if (kind === "op") return opSqlite(asOpDatabase(connection), openOpDatabase);
  if (kind === "queued") {
    return createQueuedDatabase({
      execute: async (sql, params) => runStatement(connection, sql, [...params]),
    });
  }
  return betterSqlite3(connection);
}

export const appTables = `
  CREATE TABLE IF NOT EXISTS lists (id TEXT PRIMARY KEY, name TEXT NOT NULL);
  CREATE TABLE IF NOT EXISTS todos (
    id TEXT PRIMARY KEY,
    list_id TEXT REFERENCES lists(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    done BOOLEAN NOT NULL DEFAULT 0,
    rank INTEGER,
    tags JSON
  );
`;

export type OpenDeviceOptions = Partial<Omit<EventLogOptions, "db">> & {
  connection?: Connection;
  kind?: ConnectionKind;
  schema?: string;
};

export type TestDevice = {
  connection: Connection;
  events: EventLog;
  /** Runs SQL as the app would, on its own connection. */
  run: (sql: string, ...params: SqlValue[]) => SqlRow[];
  rows: (table: string) => SqlRow[];
  /** What the event log has recorded and not sent, for example `"update:t1"`. */
  queue: () => Promise<string[]>;
};

/** A device of an app that has `lists` and `todos`. */
export async function openDevice(options: OpenDeviceOptions = {}): Promise<TestDevice> {
  const { kind = "shared", schema = appTables, ...logOptions } = options;
  const needsFile = kind === "expo" || kind === "op";
  const connection = options.connection ?? connect(needsFile ? createFile() : undefined);
  const db = eventLogDatabase(connection, kind);
  const events = await openEventLog({
    db,
    migrate: { version: "1", run: () => connection.exec(schema) },
    tables: { lists: {}, todos: { columns: { list_id: { field: "listId" } } } },
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
    ...logOptions,
  });
  if (kind === "expo" || kind === "op") cleanups.push(() => void events.close());
  return {
    connection,
    events,
    run: (sql, ...params) => runStatement(connection, sql, params),
    rows: (table) => runStatement(connection, `SELECT * FROM ${table} ORDER BY 1`),
    queue: async () => (await events.pendingEvents()).map(({ type, key }) => `${type}:${key}`),
  };
}

/** Refuses edits that were not made on top of the newest accepted one. */
export function createConflictCheckingBackend(): MockSyncBackend {
  const backend: MockSyncBackend = createMockSyncBackend({
    rejectPush: (event) => {
      if (backend.events.some((stored) => stored.eventId === event.eventId)) return undefined;
      const head = backend.events.filter((stored) => stored.key === event.key).at(-1);
      if ((head?.eventId ?? null) === event.baseVersion) return undefined;
      return { message: "stale base", code: "CONFLICT", retryable: false };
    },
  });
  return backend;
}
