import { createCollection } from "@tanstack/react-db";
import type { SyncHandlersConfig } from "event-sourced-collection";
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";

import type { LoadingMode } from "./benchmark-step.ts";
import type { LibraryItem } from "./library-item.ts";

/** Counts and times every statement sent to the SQLite worker. */
export type SqlActivity = {
  statements: number;
  transactions: number;
  /** Time during which at least one statement was in flight. */
  busyMs: number;
};

export type OpenMilestones = { modulesLoadedAt: number; sqliteOpenedAt: number };

type SqlDatabase = {
  execute: (sql: string, params?: ReadonlyArray<unknown>) => Promise<ReadonlyArray<unknown>>;
};

function observeSql<TDatabase extends SqlDatabase>(
  database: TDatabase,
  activity: SqlActivity,
): TDatabase {
  const execute = database.execute.bind(database);
  let inFlight = 0;
  let busySince = 0;
  database.execute = async (sql, params) => {
    activity.statements++;
    if (sql.trimStart().startsWith("BEGIN")) activity.transactions++;
    if (inFlight === 0) busySince = performance.now();
    inFlight++;
    try {
      return await execute(sql, params);
    } finally {
      inFlight--;
      if (inFlight === 0) activity.busyMs += performance.now() - busySince;
    }
  };
  return database;
}

const lockWaitMs = 30_000;

/**
 * The page before this one may still hold the database: its SQLite worker first
 * finishes the statement it is running. The library waits for that itself, so
 * only steps that open the file without the library need this.
 */
export async function openWhenUnlocked<TDatabase>(
  open: () => Promise<TDatabase>,
): Promise<TDatabase> {
  const giveUpAt = performance.now() + lockWaitMs;
  for (;;) {
    try {
      return await open();
    } catch (error) {
      if (performance.now() > giveUpAt) throw error;
      console.warn("database still locked by the previous page");
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
}

export async function loadPersistenceModules(
  activity: SqlActivity,
  milestones: OpenMilestones = { modulesLoadedAt: 0, sqliteOpenedAt: 0 },
) {
  const persistence = await import("@tanstack/browser-db-sqlite-persistence");
  milestones.modulesLoadedAt = performance.now();
  return {
    ...persistence,
    createCollection,
    openBrowserWASQLiteOPFSDatabase: async (options: { databaseName: string }) => {
      const database = await persistence.openBrowserWASQLiteOPFSDatabase(options);
      milestones.sqliteOpenedAt = performance.now();
      return observeSql(database, activity);
    },
  };
}

export function createBenchmarkDatabase(options: {
  databaseName: string;
  loading?: LoadingMode;
  sync?: SyncHandlersConfig;
  pushBatchSize?: number;
}) {
  const sql: SqlActivity = { statements: 0, transactions: 0, busyMs: 0 };
  const milestones: OpenMilestones = { modulesLoadedAt: 0, sqliteOpenedAt: 0 };
  /** When each informational log line was written, which marks the engine's own open steps. */
  const logTimes = new Map<string, number>();
  const recordLogTime = (message: string) => {
    if (!logTimes.has(message)) logTimes.set(message, performance.now());
  };

  // Ignored by library versions that do not have these options.
  const loadingFor = (part: "history" | "items") =>
    options.loading === part || options.loading === "both" ? "onDemand" : "all";

  const items = {
    getKey: (item: LibraryItem) => item.id,
    indexes: [{ select: (item: LibraryItem) => item.createdAt, name: "by-created-at" }],
    loading: loadingFor("items"),
  };

  const handle = createBrowserEventSourcedDB({
    databaseName: options.databaseName,
    collections: { items },
    eventHistory: loadingFor("history"),
    sync: options.sync,
    pushBatchSize: options.pushBatchSize,
    debug: {
      debug: () => {},
      info: recordLogTime,
      warn: recordLogTime,
      error: (message, data) => console.error(message, data),
    },
    modules: () => loadPersistenceModules(sql, milestones) as never,
  });
  return { handle, sql, milestones, logTimes };
}

export type BenchmarkDatabase = Awaited<
  ReturnType<ReturnType<typeof createBenchmarkDatabase>["handle"]["ensureDb"]>
>;
