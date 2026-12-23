/**
 * Shared driver of the crash oracles: reopens a copy of the database as it was
 * after every commit of the last step. It registers no tests.
 */
import Database from "better-sqlite3";

import type { ServerEvent } from "../../core/types";
import {
  createNoteServer,
  Device,
  foldServerLog,
  openCollectionLibrary,
  step,
  type OpenLibrary,
  type Rows,
  type SyncHistory,
} from "./sync-histories";

type DiskCopy = { file: Buffer; serverLog: ServerEvent[] };
export type Reopened = {
  commit: number;
  opened: Rows;
  synced: Rows;
  queued: number;
  server: Rows;
  nextEdit: { shown: Rows; server: Rows; lastTitle: unknown; unsent: number };
};

/** Number of the edit made after the crash. No history is this long. */
export const nextEditStep = 99;

/** Calls `onCommit` whenever a statement left new data on disk. */
function watchCommits(sqlite: Database.Database, onCommit: () => void): Database.Database {
  const readChanges = sqlite.prepare("SELECT total_changes()").pluck();
  let seenChanges = readChanges.get();
  const noticeCommit = () => {
    if (sqlite.inTransaction) return;
    const changes = readChanges.get();
    if (changes === seenChanges) return;
    seenChanges = changes;
    onCommit();
  };
  const bindTo = (target: object, property: string | symbol) => {
    const member: unknown = Reflect.get(target, property, target);
    return typeof member === "function" ? member.bind(target) : member;
  };
  return new Proxy(sqlite, {
    get(database, property) {
      if (property === "exec") {
        return (sql: string) => {
          database.exec(sql);
          noticeCommit();
        };
      }
      if (property !== "prepare") return bindTo(database, property);
      return (sql: string) =>
        new Proxy(database.prepare(sql), {
          get(statement, statementProperty) {
            if (statementProperty !== "run") return bindTo(statement, statementProperty);
            return (...values: unknown[]) => {
              const result = statement.run(...values);
              noticeCommit();
              return result;
            };
          },
        });
    },
  });
}

async function reopenCopy(
  history: SyncHistory,
  copy: DiskCopy,
  openLibrary: OpenLibrary,
): Promise<Omit<Reopened, "commit">> {
  const server = createNoteServer(history.pageSize);
  for (const event of copy.serverLog) {
    server.seed({ ...event, clientId: event.clientId ?? undefined });
  }
  const device = new Device(server, history, openLibrary, new Database(copy.file));
  try {
    await device.start();
    const opened = device.open.rows();
    await device.open.sync();
    const queued = await device.open.queued();
    const synced = device.open.rows();
    const serverRows = foldServerLog(server.events);
    await device.runOwned(step("writeBoth"), nextEditStep);
    await device.open.sync();
    const nextEdit = {
      shown: device.open.rows(),
      server: foldServerLog(server.events),
      lastTitle: server.events.at(-1)?.payload.title,
      unsent: (await device.open.queued()) + (await device.open.parked()).length,
    };
    return { opened, synced, queued, server: serverRows, nextEdit };
  } finally {
    device.close();
  }
}

export async function crashDuringLastStep(
  history: SyncHistory,
  observe: (checkpoint: string, value: unknown) => void,
  openLibrary: OpenLibrary = openCollectionLibrary,
): Promise<void> {
  const server = createNoteServer(history.pageSize);
  const sqlite = new Database(":memory:");
  const copies: DiskCopy[] = [];
  let inLastStep = false;
  const watched = watchCommits(sqlite, () => {
    if (inLastStep) copies.push({ file: sqlite.serialize(), serverLog: [...server.events] });
  });
  const device = new Device(server, history, openLibrary, watched);
  try {
    await device.start();
    for (const [stepIndex, current] of history.steps.entries()) {
      inLastStep = stepIndex === history.steps.length - 1;
      await device.runOwned(current, stepIndex);
    }
    for (const [commit, copy] of copies.entries()) {
      observe("reopened", { commit, ...(await reopenCopy(history, copy, openLibrary)) });
    }
  } catch (error) {
    observe("error", error instanceof Error ? error.message : String(error));
  } finally {
    device.close();
  }
}
