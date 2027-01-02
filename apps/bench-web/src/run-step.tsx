import { createRoot, type Root } from "react-dom/client";
import { createMockSyncBackend } from "event-sourced-collection/testing";

import type { BenchmarkStep, ListQuery, StepMeasurements } from "./benchmark-step.ts";
import {
  createBenchmarkDatabase,
  loadPersistenceModules,
  openWhenUnlocked,
  type BenchmarkDatabase,
  type SqlActivity,
} from "./database.ts";
import { makeEventHistory } from "./fixture-history.ts";
import { ItemList } from "./ItemList.tsx";
import {
  createdAtOfNewest,
  makeLibraryItem,
  makeLibraryItems,
  type LibraryItem,
} from "./library-item.ts";

type MemoryMeasuringPerformance = Performance & {
  measureUserAgentSpecificMemory?: () => Promise<{ bytes: number }>;
};

/** Every collection the library opens, in the order it creates them. */
const persistedCollections: ReadonlyArray<{
  id: string;
  getKey: (row: Record<string, unknown>) => string;
}> = [
  { id: "outbox", getKey: (row) => String(row.eventId) },
  { id: "inbox", getKey: (row) => String(row.eventId) },
  { id: "deadletter", getKey: (row) => String(row.eventId) },
  { id: "syncmeta", getKey: (row) => String(row.id) },
  { id: "rowversions", getKey: (row) => String(row.id) },
  { id: "outboxjournal", getKey: (row) => String(row.id) },
  { id: "items", getKey: (row) => String(row.id) },
];

async function measureMemoryBytes(): Promise<number | undefined> {
  const measure = (performance as MemoryMeasuringPerformance).measureUserAgentSpecificMemory;
  if (!measure || !crossOriginIsolated) return undefined;
  return (await measure.call(performance)).bytes;
}

/** Renders the list and lets a caller wait for a DOM state to be committed. */
function renderItemList(
  database: BenchmarkDatabase,
  createdSince?: number,
): {
  root: Root;
  whenCommitted: (isExpected: () => boolean) => Promise<number>;
} {
  let checkWaiter: (() => void) | undefined;
  const root = createRoot(document.getElementById("root")!);
  root.render(
    <ItemList
      database={database}
      createdSince={createdSince}
      onRowsCommitted={() => checkWaiter?.()}
    />,
  );
  return {
    root,
    whenCommitted: (isExpected) =>
      new Promise((resolve) => {
        checkWaiter = () => {
          if (!isExpected()) return;
          checkWaiter = undefined;
          resolve(performance.now());
        };
        checkWaiter();
      }),
  };
}

/** Oldest row the list asks for, or `undefined` when it asks with `limit` alone. */
function listStart(step: { rows: number; listQuery?: ListQuery }): number | undefined {
  return step.listQuery === "range" ? createdAtOfNewest(step.rows, 50) : undefined;
}

const findRow = (id: string) => document.querySelector(`[data-item-id="${id}"]`);

function snapshotSql(sql: SqlActivity): SqlActivity {
  return { ...sql };
}

function sqlSince(sql: SqlActivity, before: SqlActivity): StepMeasurements {
  return {
    sqlStatements: sql.statements - before.statements,
    sqlTransactions: sql.transactions - before.transactions,
    sqlBusyMs: sql.busyMs - before.busyMs,
  };
}

/** The previous page's worker can hold its file lock for a moment after the reload. */
async function removeWhenUnlocked(
  directory: FileSystemDirectoryHandle,
  name: string,
): Promise<void> {
  const giveUpAt = performance.now() + 5_000;
  while (true) {
    try {
      await directory.removeEntry(name, { recursive: true });
      return;
    } catch (error) {
      if (performance.now() > giveUpAt) throw error;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
}

async function clearStorage(): Promise<StepMeasurements> {
  const directory = await navigator.storage.getDirectory();
  const names: string[] = [];
  for await (const name of (directory as unknown as { keys: () => AsyncIterable<string> }).keys()) {
    names.push(name);
  }
  for (const name of names) await removeWhenUnlocked(directory, name);
  return { removedEntries: names.length };
}

async function importRows(
  step: Extract<BenchmarkStep, { kind: "import" }>,
): Promise<StepMeasurements> {
  const { handle, sql } = createBenchmarkDatabase({ databaseName: step.database });
  const database = await handle.ensureDb();
  const before = snapshotSql(sql);
  const batchMs: number[] = [];
  const startedAt = performance.now();
  for (let start = 0; start < step.rows; start += step.batchSize) {
    const batchStartedAt = performance.now();
    const batch = makeLibraryItems(start, Math.min(step.batchSize, step.rows - start));
    await database.collections.items.insert(batch).when("settled");
    batchMs.push(performance.now() - batchStartedAt);
  }
  const totalMs = performance.now() - startedAt;
  return {
    totalMs,
    firstBatchMs: batchMs[0]!,
    lastBatchMs: batchMs.at(-1)!,
    ...sqlSince(sql, before),
  };
}

/**
 * Resolves with the work's result, or `undefined` once `budgetMs` has passed.
 * The page reloads after the step, which stops whatever is still running.
 */
function withinBudget<TResult>(work: Promise<TResult>, budgetMs: number) {
  return Promise.race([
    work,
    new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), budgetMs)),
  ]);
}

async function openDatabase(
  step: Extract<BenchmarkStep, { kind: "open" }>,
): Promise<StepMeasurements> {
  const { handle, sql, milestones, logTimes } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
  });
  // `performance.now()` counts from navigation start, so it already includes
  // fetching and evaluating the page's scripts.
  const ensureDbCalledAt = performance.now();
  const database = await handle.ensureDb();
  const databaseReadyAt = performance.now();
  const openSql = snapshotSql(sql);

  const list = renderItemList(database, listStart(step));
  const firstRowsAt = await list.whenCommitted(
    () => document.querySelectorAll("[data-item-id]").length === Math.min(50, step.rows),
  );

  const recoveredAt = logTimes.get("outbox recovery complete") ?? databaseReadyAt;
  const measurements: StepMeasurements = {
    reloadToReadyMs: databaseReadyAt,
    reloadToFirstRowsMs: firstRowsAt,
    ensureDbMs: databaseReadyAt - ensureDbCalledAt,
    stepScriptsMs: ensureDbCalledAt,
    stepModulesMs: milestones.modulesLoadedAt - ensureDbCalledAt,
    stepOpenSqliteMs: milestones.sqliteOpenedAt - milestones.modulesLoadedAt,
    stepLoadAndRecoverMs: recoveredAt - milestones.sqliteOpenedAt,
    stepInboxReplayAndCountsMs: databaseReadyAt - recoveredAt,
    stepRenderMs: firstRowsAt - databaseReadyAt,
    openSqlStatements: openSql.statements,
    openSqlBusyMs: openSql.busyMs,
    itemsInMemory: database.collections.items.size,
    historyRowsInMemory:
      database.collections.outbox.size +
      database.collections.inbox.size +
      database.collections.rowversions.size,
  };
  if (step.measureMemory) {
    const bytes = await measureMemoryBytes();
    if (bytes !== undefined) measurements.memoryMegabytes = bytes / 1024 / 1024;
  }
  return measurements;
}

/** Loads each persisted collection alone, one after another, to see which one costs what. */
async function openEachCollection(
  step: Extract<BenchmarkStep, { kind: "openEachCollection" }>,
): Promise<StepMeasurements> {
  const sql: SqlActivity = { statements: 0, transactions: 0, busyMs: 0 };
  const modules = await loadPersistenceModules(sql);
  const sqlite = await openWhenUnlocked(() =>
    modules.openBrowserWASQLiteOPFSDatabase({ databaseName: step.database }),
  );
  const persistence = modules.createBrowserWASQLitePersistence({ database: sqlite });
  const measurements: StepMeasurements = {};
  for (const { id, getKey } of persistedCollections) {
    const before = snapshotSql(sql);
    const startedAt = performance.now();
    const collection = modules.createCollection(
      modules.persistedCollectionOptions<Record<string, unknown>, string>({
        id,
        getKey,
        persistence,
        schemaVersion: 1,
        gcTime: Number.POSITIVE_INFINITY,
      }),
    );
    await collection.preload();
    measurements[`${id}Ms`] = performance.now() - startedAt;
    measurements[`${id}SqlMs`] = sql.busyMs - before.busyMs;
    measurements[`${id}Rows`] = collection.size;
  }
  return measurements;
}

async function addRows(
  step: Extract<BenchmarkStep, { kind: "addRows" }>,
): Promise<StepMeasurements> {
  const { handle, sql } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
  });
  const database = await handle.ensureDb();
  const list = renderItemList(database, listStart(step));
  await list.whenCommitted(() => document.querySelectorAll("[data-item-id]").length > 0);
  const newItems = makeLibraryItems(step.offset, step.count);
  const before = snapshotSql(sql);
  const startedAt = performance.now();
  if (step.mode === "oneCall") {
    await database.collections.items.insert(newItems).when("settled");
  } else {
    for (const item of newItems) await database.collections.items.insert(item).when("settled");
  }
  return { totalMs: performance.now() - startedAt, ...sqlSince(sql, before) };
}

async function writeOneRowRepeatedly(
  step: Extract<BenchmarkStep, { kind: "singleWrites" }>,
): Promise<StepMeasurements> {
  const { handle, sql } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
  });
  const { items } = (await handle.ensureDb()).collections;
  const list = renderItemList(handle.db, listStart(step));
  await list.whenCommitted(() => document.querySelectorAll("[data-item-id]").length > 0);

  const result = {
    insertUiMs: [] as number[],
    insertDiskMs: [] as number[],
    updateUiMs: [] as number[],
    updateDiskMs: [] as number[],
    deleteUiMs: [] as number[],
    deleteDiskMs: [] as number[],
  };

  async function timeWrite(
    write: () => { when: (state: "settled") => Promise<unknown> },
    isShown: () => boolean,
    uiSamples: number[],
    diskSamples: number[],
  ): Promise<void> {
    const startedAt = performance.now();
    const shown = list.whenCommitted(isShown).then((shownAt) => shownAt - startedAt);
    const stored = write()
      .when("settled")
      .then(() => performance.now() - startedAt);
    uiSamples.push(await shown);
    diskSamples.push(await stored);
  }

  const before = snapshotSql(sql);
  for (let repeat = 0; repeat < step.repeats; repeat++) {
    // Newest by `createdAt`, so the row is always on screen.
    const item: LibraryItem = makeLibraryItem(step.offset + repeat);
    const updatedTitle = `Renamed ${repeat}`;
    await timeWrite(
      () => items.insert(item),
      () => findRow(item.id) !== null,
      result.insertUiMs,
      result.insertDiskMs,
    );
    await timeWrite(
      () =>
        items.update(item.id, (draft) => {
          draft.title = updatedTitle;
        }),
      () => findRow(item.id)?.textContent?.includes(updatedTitle) === true,
      result.updateUiMs,
      result.updateDiskMs,
    );
    await timeWrite(
      () => items.delete(item.id),
      () => findRow(item.id) === null,
      result.deleteUiMs,
      result.deleteDiskMs,
    );
  }
  const activity = sqlSince(sql, before);
  const writeCount = step.repeats * 3;
  return {
    ...result,
    sqlStatementsPerWrite: (activity.sqlStatements as number) / writeCount,
    sqlTransactionsPerWrite: (activity.sqlTransactions as number) / writeCount,
  };
}

/** Writes a finished database straight through TanStack persistence, in bulk. */
async function writeFixture(
  step: Extract<BenchmarkStep, { kind: "writeFixture" }>,
): Promise<StepMeasurements> {
  // Lets the library create its own identity row and tables first.
  const { handle } = createBenchmarkDatabase({ databaseName: step.database });
  const empty = await handle.ensureDb();
  const clientId = empty.collections.syncmeta.get("singleton")?.clientId ?? null;
  if (step.history === "pulled") {
    await empty.collections.syncmeta
      .update("singleton", (draft) => {
        draft.pullCursor = step.rows;
      })
      .when("settled");
  }
  await handle.close();

  const sql: SqlActivity = { statements: 0, transactions: 0, busyMs: 0 };
  const modules = await loadPersistenceModules(sql);
  const sqlite = await openWhenUnlocked(() =>
    modules.openBrowserWASQLiteOPFSDatabase({ databaseName: step.database }),
  );
  const persistence = modules.createBrowserWASQLitePersistence({ database: sqlite });
  const items = makeLibraryItems(0, step.rows);
  const { eventRows, rowVersions } = makeEventHistory(items, step.history, clientId);
  const rowsByCollection: Record<string, Array<Record<string, unknown>>> = {
    [step.history === "pulled" ? "inbox" : "outbox"]: eventRows,
    rowversions: rowVersions,
    items,
  };
  for (const { id, getKey } of persistedCollections) {
    const rows = rowsByCollection[id];
    if (!rows) continue;
    const collection = modules.createCollection(
      modules.persistedCollectionOptions<Record<string, unknown>, string>({
        id,
        getKey,
        persistence,
        schemaVersion: 1,
        gcTime: Number.POSITIVE_INFINITY,
      }),
    );
    await collection.preload();
    for (let start = 0; start < rows.length; start += 1000) {
      await collection.insert(rows.slice(start, start + 1000)).when("settled");
    }
  }
  await sqlite.close?.();
  return { rowsWritten: step.rows };
}

async function pushEverything(
  step: Extract<BenchmarkStep, { kind: "push" }>,
): Promise<StepMeasurements> {
  const backend = createMockSyncBackend({ backendId: "benchmark" });
  const { handle, sql } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
    pushBatchSize: step.batchSize,
    // Push only: pulling the echoes back is measured by the pull step.
    sync: { pushEvents: backend.push },
  });
  const database = await handle.ensureDb();
  const before = snapshotSql(sql);
  const startedAt = performance.now();
  const outcome = await withinBudget(database.sync(), step.budgetMs);
  const totalMs = performance.now() - startedAt;
  if (outcome && outcome.errors.length > 0) throw outcome.errors[0];
  return {
    totalMs,
    eventsReceivedByServer: backend.events.length,
    finished: outcome ? 1 : 0,
    ...sqlSince(sql, before),
  };
}

async function pullEverything(
  step: Extract<BenchmarkStep, { kind: "pull" }>,
): Promise<StepMeasurements> {
  const backend = createMockSyncBackend({ backendId: "benchmark", pageSize: step.pageSize });
  for (const item of makeLibraryItems(step.offset, step.count)) {
    backend.seed({
      collectionId: "items",
      key: item.id,
      payload: item,
      eventId: `remote-${item.id}`,
    });
  }
  const { handle, sql } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
    sync: {
      // The server's sequence continues after what the device already has.
      pullEvents: async ({ since }) => {
        const page = await backend.pull(Math.max(0, since - step.offset));
        const events = page.events.map((event) => ({
          ...event,
          globalSeq: event.globalSeq + step.offset,
        }));
        return { ...page, events, cursor: String(Number(page.cursor) + step.offset) };
      },
    },
  });
  const database = await handle.ensureDb();
  const rowsBefore = database.collections.items.size;
  const before = snapshotSql(sql);
  const startedAt = performance.now();
  const outcome = await withinBudget(database.sync(), step.budgetMs);
  const totalMs = performance.now() - startedAt;
  if (outcome && outcome.errors.length > 0) throw outcome.errors[0];
  return {
    totalMs,
    rowsApplied: database.collections.items.size - rowsBefore,
    finished: outcome ? 1 : 0,
    ...sqlSince(sql, before),
  };
}

export function runStep(step: BenchmarkStep): Promise<StepMeasurements> {
  switch (step.kind) {
    case "clearStorage":
      return clearStorage();
    case "import":
      return importRows(step);
    case "writeFixture":
      return writeFixture(step);
    case "open":
      return openDatabase(step);
    case "openEachCollection":
      return openEachCollection(step);
    case "addRows":
      return addRows(step);
    case "singleWrites":
      return writeOneRowRepeatedly(step);
    case "push":
      return pushEverything(step);
    case "pull":
      return pullEverything(step);
  }
}
