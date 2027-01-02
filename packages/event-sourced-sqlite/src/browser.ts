import {
  createQueuedDatabase,
  type EventLogDatabase,
  type SqlRow,
  type SqlValue,
} from "./database";

/** The part of TanStack's `BrowserWASQLiteDatabase` that is used. */
export type WorkerDatabase = {
  execute: <TRow = unknown>(
    sql: string,
    params?: ReadonlyArray<unknown>,
  ) => Promise<ReadonlyArray<TRow>>;
  close?: () => Promise<void> | void;
};

const busyFilePattern =
  /sqlite3_open_v2|NoModificationAllowedError|database is locked|unable to open/;

export type BrowserDatabaseOptions = {
  /** How long to wait for another page to let go of the file. Defaults to 5 seconds. */
  retryForMs?: number;
  /**
   * Keeps the file for this tab, which allows SQLite's write-ahead log: small commits
   * become cheaper and large imports slower. A second tab cannot open the database.
   * Once used, the file can only be opened with this setting.
   */
  exclusive?: boolean;
};

/**
 * Opens a database in the browser's private file system. After a reload the
 * old page's worker can hold the file for a moment, so opening is retried.
 *
 * @example
 * ```ts
 * import { openBrowserWASQLiteOPFSDatabase } from "@tanstack/browser-db-sqlite-persistence"
 *
 * const db = await openBrowserDatabase(() =>
 *   openBrowserWASQLiteOPFSDatabase({ databaseName: "app.sqlite" }),
 * )
 * ```
 */
export async function openBrowserDatabase(
  openDatabase: () => Promise<WorkerDatabase>,
  options: BrowserDatabaseOptions = {},
): Promise<EventLogDatabase> {
  const deadline = Date.now() + (options.retryForMs ?? 5_000);
  for (;;) {
    let database: WorkerDatabase | undefined;
    try {
      database = await openDatabase();
      if (options.exclusive) {
        await database.execute("PRAGMA locking_mode = EXCLUSIVE");
        await database.execute("PRAGMA journal_mode = WAL");
        await database.execute("PRAGMA synchronous = FULL");
      }
      return createWorkerDatabase(database);
    } catch (error) {
      await database?.close?.();
      const message = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
      if (!busyFilePattern.test(message) || Date.now() > deadline) throw error;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
}

export function createWorkerDatabase(database: WorkerDatabase): EventLogDatabase {
  return createQueuedDatabase({
    execute: async (sql: string, params: ReadonlyArray<SqlValue>) =>
      (await database.execute<SqlRow>(sql, params)) as SqlRow[],
    close: async () => {
      await database.close?.();
    },
  });
}
