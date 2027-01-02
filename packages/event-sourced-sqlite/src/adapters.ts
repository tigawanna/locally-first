import { createSyncDatabase, type EventLogDatabase, type SqlRow, type SqlValue } from "./database";
import type { SyncConnection } from "./database";

/** How long the app's own statements wait when the event log is just committing. */
const APP_BUSY_TIMEOUT_MS = 5_000;

function readPragma(connection: SyncConnection, name: string): SqlValue {
  const [row] = connection.execute(`PRAGMA ${name}`, []);
  return row ? (Object.values(row)[0] ?? null) : null;
}

/**
 * Prepares the app's connection and a second one to the same file. Foreign keys
 * are a setting of each connection, so the second one follows the first.
 */
function connect(app: SyncConnection, engine: SyncConnection): EventLogDatabase {
  try {
    if (readPragma(app, "busy_timeout") === 0) {
      app.execute(`PRAGMA busy_timeout = ${APP_BUSY_TIMEOUT_MS}`, []);
    }
    engine.execute(
      `PRAGMA foreign_keys = ${readPragma(app, "foreign_keys") === 1 ? "ON" : "OFF"}`,
      [],
    );
    // Readers and one writer at the same time.
    engine.execute("PRAGMA journal_mode = WAL", []);
    // Waiting inside SQLite would block the code that holds the lock.
    engine.execute("PRAGMA busy_timeout = 0", []);
  } catch (error) {
    engine.close?.();
    throw error;
  }
  return createSyncDatabase({ app, engine });
}

function splitPath(path: string): { directory: string; name: string } {
  const slash = path.lastIndexOf("/");
  return { directory: path.slice(0, slash), name: path.slice(slash + 1) };
}

function requireFile(path: string): void {
  if (path !== "" && !path.includes(":memory:")) return;
  throw new Error(
    "The event log opens the database file a second time, so it cannot be in memory.",
  );
}

/** The part of expo-sqlite's `SQLiteDatabase` that is used. */
export type ExpoDatabase = {
  readonly databasePath: string;
  readonly options: object;
  getAllSync: (source: string, params: SqlValue[]) => unknown[];
  closeSync: () => void;
};

/**
 * Uses a database opened with expo-sqlite. Set `PRAGMA foreign_keys` on it
 * before this call if the app relies on it.
 *
 * @example
 * ```ts
 * import { openDatabaseSync } from "expo-sqlite"
 *
 * const database = openDatabaseSync("app.db", { enableChangeListener: true })
 * const events = await openEventLog({ db: expoSqlite(database, openDatabaseSync), tables })
 * ```
 */
export function expoSqlite(
  database: ExpoDatabase,
  openDatabaseSync: (
    name: string,
    options: { useNewConnection: boolean },
    directory: string,
  ) => ExpoDatabase,
): EventLogDatabase {
  requireFile(database.databasePath);
  const { directory, name } = splitPath(database.databasePath);
  const own = openDatabaseSync(name, { ...database.options, useNewConnection: true }, directory);
  const connectionTo = (target: ExpoDatabase): SyncConnection => ({
    execute: (sql, params) => target.getAllSync(sql, [...params]) as SqlRow[],
  });
  return connect(connectionTo(database), {
    ...connectionTo(own),
    close: () => own.closeSync(),
  });
}

/** The part of op-sqlite's `DB` that is used. */
export type OpDatabase = {
  executeSync: (query: string, params?: SqlValue[]) => { rows: unknown[] };
  getDbPath: () => string;
  close: () => void;
};

/**
 * op-sqlite (19.0.8 and 19.1.0) can abort the whole app when a closed connection
 * is garbage collected: it mistakes the collecting thread for the connection's own
 * ended thread, whose id Android has given out again. So closed ones stay in memory.
 */
const closedOpConnections: OpDatabase[] = [];

/**
 * Uses a database opened with op-sqlite. An encrypted database needs its key
 * again for the second connection.
 *
 * @example
 * ```ts
 * import { open } from "@op-engineering/op-sqlite"
 *
 * const database = open({ name: "app.db" })
 * const events = await openEventLog({ db: opSqlite(database, open), tables })
 * ```
 */
export function opSqlite(
  database: OpDatabase,
  open: (options: { name: string; location: string; encryptionKey?: string }) => OpDatabase,
  options: { encryptionKey?: string } = {},
): EventLogDatabase {
  const path = database.getDbPath();
  requireFile(path);
  const { directory, name } = splitPath(path);
  const own = open({ ...options, name, location: directory });
  const connectionTo = (target: OpDatabase): SyncConnection => ({
    execute: (sql, params) => target.executeSync(sql, [...params]).rows as SqlRow[],
  });
  return connect(connectionTo(database), {
    ...connectionTo(own),
    close: () => {
      closedOpConnections.push(own);
      own.close();
    },
  });
}

/** The part of better-sqlite3's `Database` that is used. */
export type BetterSqlite3Database = {
  prepare: (sql: string) => {
    readonly reader: boolean;
    // The published types describe the parameters of each statement separately.
    all: (...params: any[]) => unknown[];
    run: (...params: any[]) => unknown;
  };
};

/**
 * Uses a better-sqlite3 database, for Node, Electron and tests. It has no
 * asynchronous calls that could interfere, so the event log shares its connection.
 */
export function betterSqlite3(database: BetterSqlite3Database): EventLogDatabase {
  const connection: SyncConnection = {
    execute: (sql, params) => {
      const statement = database.prepare(sql);
      if (statement.reader) return statement.all(...params) as SqlRow[];
      statement.run(...params);
      return [];
    },
  };
  connection.execute("PRAGMA journal_mode = WAL", []);
  return createSyncDatabase({ app: connection, engine: connection });
}
