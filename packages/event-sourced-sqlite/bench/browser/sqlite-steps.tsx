import { openBrowserWASQLiteOPFSDatabase } from "@tanstack/browser-db-sqlite-persistence";
import { createCollection } from "@tanstack/react-db";
import { createMockSyncBackend } from "event-sourced-collection/testing";
import { createRoot } from "react-dom/client";

import type {
  BenchmarkStep,
  StepMeasurements,
} from "../../../../apps/bench-web/src/benchmark-step.ts";
import { ItemList } from "../../../../apps/bench-web/src/ItemList.tsx";
import {
  type LibraryItem,
  makeLibraryItem,
  makeLibraryItems,
} from "../../../../apps/bench-web/src/library-item.ts";
import { runStep as runCollectionStep } from "../../../../apps/bench-web/src/run-step.tsx";
import {
  type EventLog,
  openBrowserDatabase,
  openEventLog,
  type SyncTransport,
} from "event-sourced-sqlite";
import { syncedCollectionOptions } from "event-sourced-sqlite/tanstack";
import { insertItems, itemTables, itemTableStatements } from "../item-table.ts";
import { timeQueries } from "./query-steps.ts";
import type { QueriesStep } from "./steps.ts";

type StepOf<TKind extends BenchmarkStep["kind"]> = Extract<BenchmarkStep, { kind: TKind }>;

async function openLog(databaseName: string, sync?: SyncTransport, pushBatchSize?: number) {
  const activity = { statements: 0, transactions: 0, busyMs: 0 };
  let fileOpenedAt = 0;
  const db = await openBrowserDatabase(
    async () => {
      const database = await openBrowserWASQLiteOPFSDatabase({ databaseName });
      fileOpenedAt = performance.now();
      return {
        close: () => database.close?.(),
        execute: async <TRow,>(sql: string, params?: ReadonlyArray<unknown>) => {
          activity.statements++;
          if (sql.startsWith("BEGIN")) activity.transactions++;
          const startedAt = performance.now();
          try {
            return await database.execute<TRow>(sql, params);
          } finally {
            activity.busyMs += performance.now() - startedAt;
          }
        },
      };
    },
    { exclusive: import.meta.env.VITE_EXCLUSIVE === "1" },
  );
  const events = await openEventLog({
    db,
    migrate: {
      version: "1",
      run: async () => {
        for (const statement of itemTableStatements) await db.execute(statement);
      },
    },
    tables: itemTables,
    sync,
    pushBatchSize,
  });
  const readActivity = () => ({
    sqlStatements: activity.statements,
    sqlTransactions: activity.transactions,
    sqlBusyMs: activity.busyMs,
  });
  const activitySince = (before: ReturnType<typeof readActivity>) => {
    const after = readActivity();
    return {
      sqlStatements: after.sqlStatements - before.sqlStatements,
      sqlTransactions: after.sqlTransactions - before.sqlTransactions,
      sqlBusyMs: after.sqlBusyMs - before.sqlBusyMs,
    };
  };
  return { events, fileOpenedAt, readActivity, activitySince };
}

function renderList(events: EventLog) {
  const items = createCollection(
    syncedCollectionOptions<LibraryItem>({ events, collectionId: "items" }),
  );
  let checkWaiter: (() => void) | undefined;
  createRoot(document.getElementById("root")!).render(
    <ItemList
      database={{ collections: { items } } as never}
      onRowsCommitted={() => checkWaiter?.()}
    />,
  );
  const whenCommitted = (isExpected: () => boolean) =>
    new Promise<number>((resolve) => {
      checkWaiter = () => {
        if (!isExpected()) return;
        checkWaiter = undefined;
        resolve(performance.now());
      };
      checkWaiter();
    });
  return { items, whenCommitted };
}

const shownRows = () => document.querySelectorAll("[data-item-id]").length;
const findRow = (id: string) => document.querySelector(`[data-item-id="${id}"]`);

async function open(step: StepOf<"open">): Promise<StepMeasurements> {
  const scriptsReadyAt = performance.now();
  const { events, fileOpenedAt, readActivity } = await openLog(step.database);
  const readyAt = performance.now();
  const openActivity = readActivity();
  const { items, whenCommitted } = renderList(events);
  const firstRowsAt = await whenCommitted(() => shownRows() === Math.min(50, step.rows));
  const measurements: StepMeasurements = {
    reloadToReadyMs: readyAt,
    reloadToFirstRowsMs: firstRowsAt,
    stepScriptsMs: scriptsReadyAt,
    stepOpenFileMs: fileOpenedAt - scriptsReadyAt,
    stepSchemaMs: readyAt - fileOpenedAt,
    stepRenderMs: firstRowsAt - readyAt,
    openSqlStatements: openActivity.sqlStatements,
    itemsInMemory: items.size,
  };
  const measure = (
    performance as Performance & {
      measureUserAgentSpecificMemory?: () => Promise<{ bytes: number }>;
    }
  ).measureUserAgentSpecificMemory;
  if (step.measureMemory && measure) {
    measurements.memoryMegabytes = (await measure.call(performance)).bytes / 1024 / 1024;
  }
  return measurements;
}

async function importRows(step: StepOf<"import">): Promise<StepMeasurements> {
  const { events, readActivity, activitySince } = await openLog(step.database);
  const before = readActivity();
  const startedAt = performance.now();
  for (let start = 0; start < step.rows; start += step.batchSize) {
    const items = makeLibraryItems(start, Math.min(step.batchSize, step.rows - start));
    await events.transaction((app) => insertItems(app, items));
  }
  return { totalMs: performance.now() - startedAt, ...activitySince(before) };
}

async function writeFixture(step: StepOf<"writeFixture">): Promise<StepMeasurements> {
  if (step.history === "pulled") {
    const backend = createMockSyncBackend({ backendId: "benchmark", pageSize: 1_000 });
    for (const item of makeLibraryItems(0, step.rows)) {
      backend.seed({ collectionId: "items", key: item.id, payload: item });
    }
    const { events } = await openLog(step.database, backend);
    await events.sync();
    await events.close();
    return {};
  }
  let backend: SyncTransport | undefined;
  if (step.history === "pushed") backend = createMockSyncBackend();
  const { events } = await openLog(step.database, backend, 100);
  for (let start = 0; start < step.rows; start += 500) {
    const items = makeLibraryItems(start, Math.min(500, step.rows - start));
    await events.transaction((app) => insertItems(app, items));
  }
  if (backend) await events.sync();
  await events.close();
  return {};
}

async function addRows(step: StepOf<"addRows">): Promise<StepMeasurements> {
  const { events, readActivity, activitySince } = await openLog(step.database);
  const { items, whenCommitted } = renderList(events);
  await whenCommitted(() => shownRows() > 0);
  const newItems = makeLibraryItems(step.offset, step.count);
  const before = readActivity();
  const startedAt = performance.now();
  if (step.mode === "oneCall") {
    await items.insert(newItems).when("settled");
  } else {
    for (const item of newItems) await items.insert(item).when("settled");
  }
  return { totalMs: performance.now() - startedAt, ...activitySince(before) };
}

async function singleWrites(step: StepOf<"singleWrites">): Promise<StepMeasurements> {
  const { events, readActivity, activitySince } = await openLog(step.database);
  const { items, whenCommitted } = renderList(events);
  await whenCommitted(() => shownRows() > 0);
  const samples: Record<string, number[]> = {};

  async function timeWrite(
    name: string,
    write: () => { when: (state: "settled") => Promise<unknown> },
    isShown: () => boolean,
  ): Promise<void> {
    const startedAt = performance.now();
    const shown = whenCommitted(isShown).then((shownAt) => shownAt - startedAt);
    const stored = write()
      .when("settled")
      .then(() => performance.now() - startedAt);
    (samples[`${name}UiMs`] ??= []).push(await shown);
    (samples[`${name}DiskMs`] ??= []).push(await stored);
  }

  const before = readActivity();
  for (let repeat = 0; repeat < step.repeats; repeat++) {
    const item = makeLibraryItem(step.offset + repeat);
    const title = `Renamed ${repeat}`;
    await timeWrite(
      "insert",
      () => items.insert(item),
      () => findRow(item.id) !== null,
    );
    await timeWrite(
      "update",
      () =>
        items.update(item.id, (draft) => {
          draft.title = title;
        }),
      () => findRow(item.id)?.textContent?.includes(title) === true,
    );
    await timeWrite(
      "delete",
      () => items.delete(item.id),
      () => findRow(item.id) === null,
    );
  }
  const activity = activitySince(before);
  return {
    ...samples,
    sqlStatementsPerWrite: activity.sqlStatements / (step.repeats * 3),
  };
}

async function push(step: StepOf<"push">): Promise<StepMeasurements> {
  const backend = createMockSyncBackend({ backendId: "benchmark" });
  const { events, readActivity, activitySince } = await openLog(
    step.database,
    {
      push: backend.push,
      // The other variant has no pull either. Echoes are measured by the pull step.
      pull: async (since) => ({ events: [], cursor: String(since), hasMore: false }),
    },
    step.batchSize,
  );
  const before = readActivity();
  const startedAt = performance.now();
  const result = await events.sync();
  if (result.pushError) throw result.pushError;
  return {
    totalMs: performance.now() - startedAt,
    eventsReceivedByServer: backend.events.length,
    ...activitySince(before),
  };
}

async function pull(step: StepOf<"pull">): Promise<StepMeasurements> {
  const backend = createMockSyncBackend({ backendId: "benchmark", pageSize: step.pageSize });
  for (const item of makeLibraryItems(step.offset, step.count)) {
    backend.seed({
      collectionId: "items",
      key: item.id,
      payload: item,
      eventId: `remote-${item.id}`,
    });
  }
  const { events, readActivity, activitySince } = await openLog(step.database, {
    push: backend.push,
    pull: async (since) => {
      const page = await backend.pull(Math.max(0, since - step.offset));
      return {
        events: page.events.map((event) => ({
          ...event,
          globalSeq: event.globalSeq + step.offset,
        })),
        cursor: String(Number(page.cursor) + step.offset),
        hasMore: page.hasMore,
      };
    },
  });
  const before = readActivity();
  const startedAt = performance.now();
  const result = await events.sync();
  return {
    totalMs: performance.now() - startedAt,
    rowsApplied: result.applied,
    ...activitySince(before),
  };
}

export async function runSqliteQueries(step: QueriesStep): Promise<StepMeasurements> {
  const { events } = await openLog(step.database);
  const items = createCollection(
    syncedCollectionOptions<LibraryItem>({ events, collectionId: "items", evictAfterMs: 0 }),
  );
  return timeQueries(items, step.repeats);
}

export function runSqliteStep(step: BenchmarkStep): Promise<StepMeasurements> {
  switch (step.kind) {
    case "open":
      return open(step);
    case "import":
      return importRows(step);
    case "writeFixture":
      return writeFixture(step);
    case "addRows":
      return addRows(step);
    case "singleWrites":
      return singleWrites(step);
    case "push":
      return push(step);
    case "pull":
      return pull(step);
    default:
      return runCollectionStep(step);
  }
}
